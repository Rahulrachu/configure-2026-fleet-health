#!/usr/bin/env python3
"""Fleet Health transform: the Condense Custom Transform.

Consumes   : fleet-tracking   (raw GPS + CAN telemetry, schema fleet.telemetry.v1)
Produces   : vehicle-health   (kind=snapshot health score per event, kind=alert health/connectivity alerts)
             geofence-alerts  (kind=alert geofence enter/exit/breach/speeding events)

Stateful, per-vehicle stream processing:
  * 6-component weighted health score (thermal, electrical, tyres, brakes, diagnostics, driving)
  * debounced threshold alerts with cooldown and an open -> resolved lifecycle
  * predictive alerts (linear trend -> minutes until a critical threshold)
  * geofence engine (ray-casting point-in-polygon, enter/exit transitions, zone speeding, dwell)
  * telemetry-loss watchdog (vehicle silent for STALE_AFTER_S seconds)
  * per-event pipeline latency stamped on every output record

Run locally : python transform.py
On Condense : built from the root Dockerfile, published as a Custom Transform (see README).
"""
from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fleethealth import config
from fleethealth.geo import Geofence, load_geofences

log = logging.getLogger("transform")

# ---------------------------------------------------------------------------
# Tunables (all overridable by env so they can be set in the Condense ENVs tab)
# ---------------------------------------------------------------------------
TIRE_NOMINAL_KPA = float(os.getenv("TIRE_NOMINAL_KPA", "620"))
DEBOUNCE_SAMPLES = int(os.getenv("ALERT_DEBOUNCE_SAMPLES", "2"))
COOLDOWN_S = float(os.getenv("ALERT_COOLDOWN_S", "90"))
STALE_AFTER_S = float(os.getenv("STALE_AFTER_S", "20"))
SCORE_EWMA_ALPHA = float(os.getenv("SCORE_EWMA_ALPHA", "0.35"))
PREDICT_HORIZON_MIN = float(os.getenv("PREDICT_HORIZON_MIN", "15"))

WEIGHTS = {"thermal": 0.25, "electrical": 0.15, "tyres": 0.20, "brakes": 0.15, "diagnostics": 0.15, "driving": 0.10}

CRITICAL_DTC_PREFIXES = ("P030", "P0217", "P0A80", "P0524", "U0100")
DTC_TEXT = {
    "P0300": "Random/multiple cylinder misfire",
    "P0217": "Engine over-temperature condition",
    "P0524": "Engine oil pressure too low",
    "P0A80": "Replace hybrid/EV battery pack",
    "P0128": "Coolant thermostat below regulating temperature",
    "C0035": "Left front wheel speed sensor",
    "U0100": "Lost communication with ECM/PCM",
    "B1325": "Control module voltage out of range",
}


def lerp_score(x: float, good: float, bad: float, floor: float = 5.0) -> float:
    """100 at `good`, linearly down to `floor` at `bad` (works for rising or falling badness)."""
    if good == bad:
        return 100.0
    t = (x - good) / (bad - good)
    if t <= 0:
        return 100.0
    if t >= 1:
        return floor
    return 100.0 - t * (100.0 - floor)


def status_for(score: float) -> str:
    return "healthy" if score >= 80 else ("watch" if score >= 60 else "critical")


# ---------------------------------------------------------------------------
# Health scoring (pure function -> unit-testable)
# ---------------------------------------------------------------------------
def score_components(t: dict, harsh_events_5min: int = 0) -> dict:
    can = t.get("can", {})
    pt = t.get("meta", {}).get("powertrain", "ICE")
    comps: dict[str, float] = {}

    # thermal
    if pt == "EV":
        comps["thermal"] = lerp_score(can.get("battery_pack_temp_c", 30), 40, 58)
    else:
        comps["thermal"] = lerp_score(can.get("engine_coolant_temp_c", 90), 100, 118)

    # electrical (12V aux battery + EV SoC or ICE oil pressure)
    aux = lerp_score(-can.get("aux_battery_v", 13.8), -12.4, -11.4)
    if pt == "EV":
        second = lerp_score(-can.get("battery_soc_pct", 80), -20, -5)
    else:
        rpm = can.get("rpm", 0)
        second = lerp_score(-can.get("oil_pressure_kpa", 300), -150, -70) if rpm > 700 else 100.0
    comps["electrical"] = min(aux, second)

    # tyres: worst wheel decides
    tp = can.get("tire_pressure_kpa", {}) or {}
    min_tp = min(tp.values()) if tp else TIRE_NOMINAL_KPA
    comps["tyres"] = lerp_score(-min_tp, -0.90 * TIRE_NOMINAL_KPA, -0.65 * TIRE_NOMINAL_KPA)

    # brakes
    comps["brakes"] = lerp_score(-can.get("brake_pad_mm", 10), -6.0, -1.5)

    # diagnostics
    dtcs = can.get("dtc", []) or []
    diag = 100.0
    for code in dtcs:
        diag -= 70 if code.startswith(CRITICAL_DTC_PREFIXES) else 25
    comps["diagnostics"] = max(5.0, diag)

    # driving behaviour
    comps["driving"] = max(10.0, 100.0 - 18.0 * harsh_events_5min)

    return {k: round(v, 1) for k, v in comps.items()}


def weighted_score(comps: dict) -> float:
    base = sum(comps[k] * w for k, w in WEIGHTS.items())
    # a single failing subsystem must drag the vehicle down: cap at worst component + 35
    return round(min(base, min(comps.values()) + 35.0), 1)


# ---------------------------------------------------------------------------
# Alert rules: (rule_id, category, predicate(t) -> (active, severity, value, threshold, message))
# ---------------------------------------------------------------------------
def _rules(t: dict, harsh_now: bool):
    can = t.get("can", {})
    pt = t.get("meta", {}).get("powertrain", "ICE")
    out = []
    if pt == "ICE":
        v = can.get("engine_coolant_temp_c", 90)
        out.append(("ENGINE_OVERHEAT", v >= 110, "critical", v, 110, f"Coolant at {v:.0f}°C (limit 110°C)"))
        rpm, op = can.get("rpm", 0), can.get("oil_pressure_kpa", 300)
        out.append(("LOW_OIL_PRESSURE", rpm > 700 and op < 100, "critical", op, 100, f"Oil pressure {op:.0f} kPa at {rpm:.0f} rpm"))
    else:
        v = can.get("battery_pack_temp_c", 30)
        out.append(("PACK_OVERTEMP", v >= 52, "critical", v, 52, f"HV pack at {v:.0f}°C (limit 52°C)"))
        soc = can.get("battery_soc_pct", 80)
        out.append(("LOW_SOC", soc < 15, "warning", soc, 15, f"State of charge {soc:.0f}%"))
    aux = can.get("aux_battery_v", 13.8)
    out.append(("LOW_AUX_BATTERY", aux < 11.8, "warning", aux, 11.8, f"12V battery at {aux:.2f} V"))

    tp = can.get("tire_pressure_kpa", {}) or {}
    if tp:
        wheel, p = min(tp.items(), key=lambda kv: kv[1])
        sev = "critical" if p < 0.70 * TIRE_NOMINAL_KPA else "warning"
        out.append(("TIRE_PRESSURE_LOW", p < 0.80 * TIRE_NOMINAL_KPA, sev, p, round(0.80 * TIRE_NOMINAL_KPA),
                    f"{wheel.upper()} tyre at {p:.0f} kPa ({p / TIRE_NOMINAL_KPA:.0%} of nominal)"))
    pad = can.get("brake_pad_mm", 10)
    out.append(("BRAKE_WEAR", pad < 3.0, "warning", pad, 3.0, f"Brake pads at {pad:.1f} mm"))

    dtcs = can.get("dtc", []) or []
    crit = any(c.startswith(CRITICAL_DTC_PREFIXES) for c in dtcs)
    desc = ", ".join(f"{c} {DTC_TEXT.get(c, '')}".strip() for c in dtcs)
    out.append(("DTC_ACTIVE", bool(dtcs), "critical" if crit else "warning", len(dtcs), 0, f"Fault code: {desc}"))

    acc = can.get("accel_long_mps2", 0.0)
    out.append(("HARSH_BRAKING", harsh_now, "warning", acc, -3.5, f"Harsh braking {acc:.1f} m/s²"))
    return out


TITLES = {
    "ENGINE_OVERHEAT": "Engine overheating",
    "LOW_OIL_PRESSURE": "Low oil pressure",
    "PACK_OVERTEMP": "HV battery over-temperature",
    "LOW_SOC": "Low state of charge",
    "LOW_AUX_BATTERY": "12V battery low",
    "TIRE_PRESSURE_LOW": "Tyre pressure low",
    "BRAKE_WEAR": "Brake pads worn",
    "DTC_ACTIVE": "Diagnostic trouble code",
    "HARSH_BRAKING": "Harsh braking",
    "HEALTH_DEGRADED": "Vehicle health critical",
    "PREDICT_TIRE_FAILURE": "Predicted tyre failure",
    "PREDICT_OVERHEAT": "Predicted overheating",
    "TELEMETRY_LOST": "Telemetry lost",
    "GEOFENCE_BREACH": "Restricted zone breach",
    "GEOFENCE_EXIT": "Left restricted zone",
    "ZONE_SPEEDING": "Speeding in zone",
    "DEPOT_ARRIVAL": "Arrived at depot",
    "DEPOT_DEPARTURE": "Departed depot",
    "SITE_ARRIVAL": "Arrived at customer site",
    "SITE_DEPARTURE": "Left customer site",
}
INSTANT_RULES = {"HARSH_BRAKING"}  # events, not conditions: fire once, never "resolve"


def slope_per_s(samples: deque) -> float | None:
    """Least-squares slope of (t_ms, value) samples, in units per second."""
    if len(samples) < 15:
        return None
    t0 = samples[0][0]
    xs = [(t - t0) / 1000.0 for t, _ in samples]
    ys = [v for _, v in samples]
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    if den < 1e-9 or xs[-1] - xs[0] < 14:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / den


@dataclass
class VehicleState:
    vehicle_id: str
    meta: dict = field(default_factory=dict)
    score: float | None = None
    last_ts: int = 0
    last_seen_wall: float = 0.0
    lost_flagged: bool = False
    last_pos: dict = field(default_factory=dict)
    streak: dict = field(default_factory=dict)        # rule -> consecutive active samples
    open_alerts: dict = field(default_factory=dict)   # rule -> alert dict
    last_fired: dict = field(default_factory=dict)    # rule -> wall seconds
    harsh: deque = field(default_factory=lambda: deque(maxlen=50))
    tire_hist: deque = field(default_factory=lambda: deque(maxlen=90))
    temp_hist: deque = field(default_factory=lambda: deque(maxlen=90))
    zones: set = field(default_factory=set)
    zone_enter_ts: dict = field(default_factory=dict)
    events: int = 0


class FleetHealthTransform:
    """Pure stream processor. `process()` takes one telemetry dict and returns
    [(topic, key, record), ...]. No Kafka inside -> fully unit-testable."""

    def __init__(self, geofences: list[Geofence], clock=time.time):
        self.geofences = geofences
        self.clock = clock
        self.vehicles: dict[str, VehicleState] = {}
        self.stats = {"processed": 0, "invalid": 0, "alerts": 0, "snapshots": 0, "started": clock()}

    # ---------------- helpers ----------------
    def _alert(self, vs: VehicleState, t: dict | None, rule: str, category: str, severity: str,
               message: str, value=None, threshold=None, state: str = "open", extra: dict | None = None) -> dict:
        pos = vs.last_pos
        a = {
            "schema": "fleet.alert.v1",
            "kind": "alert",
            "alert_id": str(uuid.uuid4()),
            "vehicle_id": vs.vehicle_id,
            "ts": int(self.clock() * 1000),
            "event_ts": (t or {}).get("ts", vs.last_ts),
            "type": rule,
            "category": category,
            "severity": severity if state == "open" else "resolved",
            "state": state,
            "title": TITLES.get(rule, rule.replace("_", " ").title()) + (" — resolved" if state == "resolved" else ""),
            "message": message,
            "value": value,
            "threshold": threshold,
            "lat": pos.get("lat"),
            "lon": pos.get("lon"),
            "driver": vs.meta.get("driver"),
            "model": vs.meta.get("model"),
            "source_event_id": (t or {}).get("event_id"),
        }
        if extra:
            a.update(extra)
        self.stats["alerts"] += 1
        return a

    def _cooldown_ok(self, vs: VehicleState, rule: str) -> bool:
        return self.clock() - vs.last_fired.get(rule, -1e9) >= COOLDOWN_S

    # ---------------- validation ----------------
    @staticmethod
    def validate(t: dict) -> str | None:
        if not isinstance(t, dict):
            return "not an object"
        if not t.get("vehicle_id"):
            return "missing vehicle_id"
        g = t.get("gps") or {}
        try:
            lat, lon = float(g["lat"]), float(g["lon"])
        except Exception:
            return "missing gps.lat/lon"
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return "gps out of range"
        if not isinstance(t.get("ts"), (int, float)):
            return "missing ts"
        return None

    @staticmethod
    def normalize(t):
        """Accept the raw event or an envelope added by an ingestion connector
        ({"data": {...}}, {"payload": "<json>"}, {"value": ...}, {"body": ...})."""
        for _ in range(3):
            if isinstance(t, (bytes, str)):
                try:
                    t = json.loads(t)
                except Exception:
                    return t
            if isinstance(t, dict) and "vehicle_id" not in t:
                inner = next((t[k] for k in ("data", "payload", "value", "body", "message") if k in t), None)
                if inner is None:
                    return t
                t = inner
            else:
                return t
        return t

    # ---------------- main entry ----------------
    def process(self, t: dict) -> list[tuple[str, str, dict]]:
        t = self.normalize(t)
        err = self.validate(t)
        if err:
            self.stats["invalid"] += 1
            log.debug("invalid telemetry dropped: %s", err)
            return []
        now_wall = self.clock()
        vid = t["vehicle_id"]
        vs = self.vehicles.get(vid) or VehicleState(vehicle_id=vid)
        self.vehicles[vid] = vs
        if t["ts"] < vs.last_ts:  # out-of-order event: keep state monotonic
            self.stats["invalid"] += 1
            return []
        vs.meta = t.get("meta", vs.meta) or vs.meta
        vs.last_ts = t["ts"]
        vs.last_seen_wall = now_wall
        vs.events += 1
        g = t["gps"]
        vs.last_pos = {"lat": g["lat"], "lon": g["lon"], "speed_kph": g.get("speed_kph", 0), "heading_deg": g.get("heading_deg", 0)}
        out: list[tuple[str, str, dict]] = []

        if vs.lost_flagged:
            vs.lost_flagged = False
            prev = vs.open_alerts.pop("TELEMETRY_LOST", None)
            out.append((config.TOPIC_HEALTH, vid, self._alert(
                vs, t, "TELEMETRY_LOST", "connectivity", "info", "Telemetry restored", state="resolved",
                extra={"resolves": prev["alert_id"] if prev else None})))

        can = t.get("can", {})
        acc = can.get("accel_long_mps2", 0.0)
        harsh_now = acc <= -3.5
        if harsh_now:
            vs.harsh.append(t["ts"])
        harsh_5 = sum(1 for x in vs.harsh if t["ts"] - x <= 300_000)

        # ---- score ----
        comps = score_components(t, harsh_5)
        raw = weighted_score(comps)
        prev_score = vs.score
        vs.score = raw if prev_score is None else round(SCORE_EWMA_ALPHA * raw + (1 - SCORE_EWMA_ALPHA) * prev_score, 1)
        # critical conditions are never smoothed away
        vs.score = min(vs.score, raw + 10)
        status = status_for(vs.score)

        # ---- threshold rules with debounce, cooldown, resolve ----
        for rule, active, sev, value, thr, msg in _rules(t, harsh_now):
            if active:
                vs.streak[f"clear:{rule}"] = 0
                vs.streak[rule] = vs.streak.get(rule, 0) + 1
                need = 1 if rule in INSTANT_RULES else DEBOUNCE_SAMPLES
                if vs.streak[rule] >= need and rule not in vs.open_alerts and self._cooldown_ok(vs, rule):
                    a = self._alert(vs, t, rule, "health", sev, msg, value, thr)
                    vs.last_fired[rule] = now_wall
                    if rule not in INSTANT_RULES:
                        vs.open_alerts[rule] = a
                    out.append((config.TOPIC_HEALTH, vid, a))
                elif rule in vs.open_alerts and sev == "critical" and vs.open_alerts[rule]["severity"] == "warning":
                    # escalation warning -> critical
                    a = self._alert(vs, t, rule, "health", sev, msg, value, thr, extra={"escalated": True})
                    vs.open_alerts[rule] = a
                    out.append((config.TOPIC_HEALTH, vid, a))
            else:
                vs.streak[rule] = 0
                clear_key = f"clear:{rule}"
                vs.streak[clear_key] = vs.streak.get(clear_key, 0) + 1
                # hysteresis: condition must stay clear for DEBOUNCE samples before resolving
                if rule in vs.open_alerts and vs.streak[clear_key] >= DEBOUNCE_SAMPLES:
                    prev = vs.open_alerts.pop(rule)
                    out.append((config.TOPIC_HEALTH, vid, self._alert(
                        vs, t, rule, "health", "info", f"Recovered · {msg}", value, thr,
                        state="resolved", extra={"resolves": prev["alert_id"]})))

        # ---- composite: health degraded ----
        if status == "critical" and "HEALTH_DEGRADED" not in vs.open_alerts and self._cooldown_ok(vs, "HEALTH_DEGRADED"):
            worst = min(comps, key=comps.get)
            a = self._alert(vs, t, "HEALTH_DEGRADED", "health", "critical",
                            f"Health score {vs.score:.0f}/100, weakest system: {worst}", vs.score, 60)
            vs.open_alerts["HEALTH_DEGRADED"] = a
            vs.last_fired["HEALTH_DEGRADED"] = now_wall
            out.append((config.TOPIC_HEALTH, vid, a))
        elif status != "critical" and "HEALTH_DEGRADED" in vs.open_alerts and vs.score >= 65:
            prev = vs.open_alerts.pop("HEALTH_DEGRADED")
            out.append((config.TOPIC_HEALTH, vid, self._alert(
                vs, t, "HEALTH_DEGRADED", "health", "info", f"Health recovered to {vs.score:.0f}/100",
                vs.score, 60, state="resolved", extra={"resolves": prev["alert_id"]})))

        # ---- predictive maintenance ----
        predictions = self._predict(vs, t, out)

        # ---- geofencing ----
        out.extend(self._geofence(vs, t))

        # ---- snapshot ----
        processed_ms = int(self.clock() * 1000)
        snapshot = {
            "schema": "fleet.health.v1",
            "kind": "snapshot",
            "vehicle_id": vid,
            "ts": processed_ms,
            "event_ts": t["ts"],
            "score": vs.score,
            "raw_score": raw,
            "status": status,
            "components": comps,
            "position": vs.last_pos,
            "signals": {k: can.get(k) for k in (
                "rpm", "engine_coolant_temp_c", "oil_pressure_kpa", "fuel_level_pct", "battery_pack_temp_c",
                "battery_soc_pct", "aux_battery_v", "tire_pressure_kpa", "brake_pad_mm", "odometer_km", "dtc") if k in can},
            "active_alerts": sorted(vs.open_alerts.keys()),
            "zones": sorted(vs.zones),
            "predictions": predictions,
            "meta": vs.meta,
            "pipeline": {"event_to_transform_ms": max(0, processed_ms - int(t["ts"])), "seq": t.get("seq")},
        }
        out.append((config.TOPIC_HEALTH, vid, snapshot))
        self.stats["processed"] += 1
        self.stats["snapshots"] += 1
        return out

    def _predict(self, vs: VehicleState, t: dict, out: list) -> dict:
        can = t.get("can", {})
        preds: dict = {}
        tp = can.get("tire_pressure_kpa") or {}
        if tp:
            vs.tire_hist.append((t["ts"], min(tp.values())))
            s = slope_per_s(vs.tire_hist)
            crit = 0.70 * TIRE_NOMINAL_KPA
            cur = vs.tire_hist[-1][1]
            # only predict once the wheel is measurably below nominal (filters sensor noise)
            if s is not None and s < -0.08 and crit < cur < 0.92 * TIRE_NOMINAL_KPA:
                eta_min = (cur - crit) / -s / 60
                preds["tyre_critical_in_min"] = round(eta_min, 1)
                if eta_min <= PREDICT_HORIZON_MIN and "PREDICT_TIRE_FAILURE" not in vs.open_alerts and self._cooldown_ok(vs, "PREDICT_TIRE_FAILURE"):
                    a = self._alert(vs, t, "PREDICT_TIRE_FAILURE", "predictive", "warning",
                                    f"Pressure falling {-s * 60:.0f} kPa/min — critical in ~{eta_min:.0f} min",
                                    round(cur), round(crit), extra={"eta_min": round(eta_min, 1)})
                    vs.open_alerts["PREDICT_TIRE_FAILURE"] = a
                    vs.last_fired["PREDICT_TIRE_FAILURE"] = self.clock()
                    out.append((config.TOPIC_HEALTH, vs.vehicle_id, a))
            elif "PREDICT_TIRE_FAILURE" in vs.open_alerts and (s is None or s >= 0):
                vs.open_alerts.pop("PREDICT_TIRE_FAILURE")
        temp_key = "battery_pack_temp_c" if "battery_pack_temp_c" in can else "engine_coolant_temp_c"
        if temp_key in can:
            vs.temp_hist.append((t["ts"], can[temp_key]))
            s = slope_per_s(vs.temp_hist)
            limit = 52 if temp_key == "battery_pack_temp_c" else 110
            cur = can[temp_key]
            # only predict inside the upper operating band (filters warm-up transients)
            if s is not None and s > 0.03 and limit - 14 <= cur < limit:
                eta_min = (limit - cur) / s / 60
                preds["overheat_in_min"] = round(eta_min, 1)
                if eta_min <= PREDICT_HORIZON_MIN / 3 and "PREDICT_OVERHEAT" not in vs.open_alerts and self._cooldown_ok(vs, "PREDICT_OVERHEAT"):
                    a = self._alert(vs, t, "PREDICT_OVERHEAT", "predictive", "warning",
                                    f"Temperature rising {s * 60:.1f}°C/min — limit in ~{max(eta_min, 0.1):.1f} min",
                                    cur, limit, extra={"eta_min": round(eta_min, 1)})
                    vs.open_alerts["PREDICT_OVERHEAT"] = a
                    vs.last_fired["PREDICT_OVERHEAT"] = self.clock()
                    out.append((config.TOPIC_HEALTH, vs.vehicle_id, a))
            elif "PREDICT_OVERHEAT" in vs.open_alerts and (s is None or s <= 0):
                vs.open_alerts.pop("PREDICT_OVERHEAT")
        return preds

    def _geofence(self, vs: VehicleState, t: dict) -> list[tuple[str, str, dict]]:
        out = []
        lat, lon = t["gps"]["lat"], t["gps"]["lon"]
        speed = t["gps"].get("speed_kph", 0) or 0
        now_inside = {g.id for g in self.geofences if g.contains(lat, lon)}
        by_id = {g.id: g for g in self.geofences}
        for gid in now_inside - vs.zones:  # ENTER
            g = by_id[gid]
            vs.zone_enter_ts[gid] = t["ts"]
            rule, sev = {
                "restricted": ("GEOFENCE_BREACH", "critical"),
                "depot": ("DEPOT_ARRIVAL", "info"),
                "customer": ("SITE_ARRIVAL", "info"),
            }.get(g.kind, (None, None))
            if rule:
                out.append((config.TOPIC_GEOFENCE, vs.vehicle_id, self._alert(
                    vs, t, rule, "geofence", sev, f"Entered {g.name} at {speed:.0f} km/h", speed, None,
                    extra={"geofence": {"id": g.id, "name": g.name, "kind": g.kind}, "transition": "enter"})))
        for gid in vs.zones - now_inside:  # EXIT
            g = by_id.get(gid)
            if not g:
                continue
            dwell_s = round((t["ts"] - vs.zone_enter_ts.pop(gid, t["ts"])) / 1000)
            rule = {"restricted": "GEOFENCE_EXIT", "depot": "DEPOT_DEPARTURE", "customer": "SITE_DEPARTURE"}.get(g.kind)
            if rule:
                out.append((config.TOPIC_GEOFENCE, vs.vehicle_id, self._alert(
                    vs, t, rule, "geofence", "info", f"Left {g.name} after {dwell_s}s", dwell_s, None,
                    extra={"geofence": {"id": g.id, "name": g.name, "kind": g.kind}, "transition": "exit", "dwell_s": dwell_s})))
        for gid in now_inside:  # SPEEDING inside speed zones
            g = by_id[gid]
            key = f"ZONE_SPEEDING:{gid}"
            if g.speed_limit_kph and speed > g.speed_limit_kph + 5:
                vs.streak[key] = vs.streak.get(key, 0) + 1
                if vs.streak[key] >= DEBOUNCE_SAMPLES and self._cooldown_ok(vs, key):
                    vs.last_fired[key] = self.clock()
                    out.append((config.TOPIC_GEOFENCE, vs.vehicle_id, self._alert(
                        vs, t, "ZONE_SPEEDING", "geofence", "warning",
                        f"{speed:.0f} km/h in {g.name} (limit {g.speed_limit_kph:.0f})", speed, g.speed_limit_kph,
                        extra={"geofence": {"id": g.id, "name": g.name, "kind": g.kind}})))
            else:
                vs.streak[key] = 0
        vs.zones = now_inside
        return out

    def watchdog(self) -> list[tuple[str, str, dict]]:
        """Call periodically: flags vehicles that stopped reporting."""
        out = []
        now = self.clock()
        for vs in self.vehicles.values():
            if vs.vehicle_id.startswith("E2E-"):  # pipeline probes (scripts/e2e_check.py)
                continue
            if not vs.lost_flagged and vs.last_seen_wall and now - vs.last_seen_wall > STALE_AFTER_S:
                vs.lost_flagged = True
                a = self._alert(vs, None, "TELEMETRY_LOST", "connectivity", "critical",
                                f"No data for {now - vs.last_seen_wall:.0f}s — last seen here", round(now - vs.last_seen_wall), STALE_AFTER_S)
                vs.open_alerts["TELEMETRY_LOST"] = a
                out.append((config.TOPIC_HEALTH, vs.vehicle_id, a))
        return out


# ---------------------------------------------------------------------------
# Runtime: Kafka loop + tiny health endpoint (Condense "Expose HTTP" / k8s probes)
# ---------------------------------------------------------------------------
class _Health(BaseHTTPRequestHandler):
    engine: FleetHealthTransform | None = None

    def do_GET(self):  # noqa: N802
        body = json.dumps({"status": "ok", "topics": {"in": config.TOPIC_TRACKING, "out": [config.TOPIC_HEALTH, config.TOPIC_GEOFENCE]},
                           "stats": self.engine.stats if self.engine else {}, "vehicles": len(self.engine.vehicles) if self.engine else 0}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    from fleethealth.kafka_io import ensure_topics, make_consumer, make_producer, produce_json

    engine = FleetHealthTransform(load_geofences(config.GEOFENCES_FILE))
    _Health.engine = engine
    port = int(os.getenv("PORT", "8081"))
    threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", port), _Health).serve_forever, daemon=True).start()

    ensure_topics(config.ALL_TOPICS)
    consumer = make_consumer(os.getenv("TRANSFORM_GROUP_ID", "fleet-health-transform"), [config.TOPIC_TRACKING])
    producer = make_producer()
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    log.info("transform up: %s -> %s, %s (geofences=%d, health on :%d)",
             config.TOPIC_TRACKING, config.TOPIC_HEALTH, config.TOPIC_GEOFENCE, len(engine.geofences), port)

    last_wd = last_log = time.time()
    while running:
        msg = consumer.poll(0.5)
        if msg is not None:
            if msg.error():
                log.warning("consumer error: %s", msg.error())
            else:
                try:
                    t = json.loads(msg.value())
                except Exception:
                    engine.stats["invalid"] += 1
                    t = None
                if t is not None:
                    for topic, key, rec in engine.process(t):
                        produce_json(producer, topic, key, rec)
                        if rec.get("kind") == "alert":
                            log.info("ALERT %-9s %-20s %s  %s", rec["severity"], rec["type"], rec["vehicle_id"], rec["message"])
        now = time.time()
        if now - last_wd >= 2:
            for topic, key, rec in engine.watchdog():
                produce_json(producer, topic, key, rec)
                log.info("ALERT %-9s %-20s %s  %s", rec["severity"], rec["type"], rec["vehicle_id"], rec["message"])
            last_wd = now
        if now - last_log >= 15:
            log.info("stats %s", engine.stats)
            last_log = now
    log.info("shutting down")
    consumer.close()
    producer.flush(5)


if __name__ == "__main__":
    main()
