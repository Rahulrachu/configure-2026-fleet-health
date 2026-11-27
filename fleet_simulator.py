#!/usr/bin/env python3
"""Synthetic fleet simulator: GPS + CAN telemetry -> fleet-tracking topic.

100% synthetic data. Never connects to or controls a real vehicle.

Sinks
  kafka  : produce straight to Condense/local Kafka topic `fleet-tracking` (default)
  http   : POST each event to a Condense HTTP input connector (INGEST_HTTP_URL)
  stdout : print JSON lines (debugging / sample generation)

Scenarios
  demo   : scripted incidents on a fixed timeline so the 3-minute demo is reproducible
  calm   : healthy fleet with only random driving events
  chaos  : random faults across the fleet

Examples
  python fleet_simulator.py                         # demo scenario -> Kafka, 1 Hz per vehicle
  python fleet_simulator.py --sink stdout --duration 5
  python fleet_simulator.py --sink http --scenario calm
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import random
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field

from fleethealth import config
from fleethealth.geo import bearing_deg, haversine_m, load_geofences

log = logging.getLogger("simulator")
TIRE_NOMINAL_KPA = float(os.getenv("TIRE_NOMINAL_KPA", "620"))


# ---------------------------------------------------------------------------
# Demo timeline (seconds after start). Mirrors docs/DEMO_SCRIPT.md.
# ---------------------------------------------------------------------------
DEMO_TIMELINE = [
    (20, "KA01-FH-1007", "overheat"),       # coolant climbs -> PREDICT_OVERHEAT -> ENGINE_OVERHEAT -> HEALTH_DEGRADED
    (30, "KA01-FH-1003", "divert_restricted"),  # rerouted through Vidhana Soudha Secure Zone -> GEOFENCE_BREACH
    (60, "KA01-FH-1011", "tyre_leak"),      # RL slow puncture -> PREDICT_TIRE_FAILURE -> TIRE_PRESSURE_LOW (escalates)
    (85, "KA01-FH-1005", "misfire"),        # DTC P0300 -> DTC_ACTIVE critical
    (110, "KA01-FH-1009", "go_dark"),       # stops reporting -> TELEMETRY_LOST (watchdog), back at +55s -> restored
    (150, "KA01-FH-1007", "cooldown"),      # driver pulls over, coolant recovers -> alerts resolve
]


@dataclass
class SimVehicle:
    vehicle_id: str
    powertrain: str
    model: str
    driver: str
    route_name: str
    path: list  # [[lat, lon], ...]
    loop: bool = True
    s: float = 0.0  # distance along path (m)
    speed_kph: float = 30.0
    target_kph: float = 38.0
    seq: int = 0
    odometer_km: float = 0.0
    coolant: float = 88.0
    pack_temp: float = 31.0
    soc: float = 82.0
    fuel: float = 70.0
    aux_v: float = 13.9
    oil: float = 320.0
    tires: dict = field(default_factory=dict)
    tire_base: dict = field(default_factory=dict)
    brake_mm: float = 9.0
    dtc: list = field(default_factory=list)
    faults: set = field(default_factory=set)
    dark_until: float = 0.0
    accel: float = 0.0
    lat: float = 0.0
    lon: float = 0.0
    heading: float = 0.0

    def __post_init__(self):
        self._recalc()

    def _recalc(self):
        self.cum = [0.0]
        for a, b in zip(self.path, self.path[1:]):
            self.cum.append(self.cum[-1] + haversine_m(a[0], a[1], b[0], b[1]))
        self.length = self.cum[-1] or 1.0

    def set_path(self, path: list, loop: bool = True):
        self.path, self.loop, self.s = path, loop, 0.0
        self._recalc()

    def locate(self):
        s = self.s % self.length if self.loop else min(self.s, self.length)
        for i in range(1, len(self.cum)):
            if s <= self.cum[i]:
                seg = self.cum[i] - self.cum[i - 1] or 1.0
                f = (s - self.cum[i - 1]) / seg
                a, b = self.path[i - 1], self.path[i]
                self.lat = a[0] + (b[0] - a[0]) * f
                self.lon = a[1] + (b[1] - a[1]) * f
                self.heading = bearing_deg(a[0], a[1], b[0], b[1])
                return
        self.lat, self.lon = self.path[-1]


class FleetSimulator:
    def __init__(self, fleet_cfg: dict, scenario: str = "demo", speedup: float = 6.0, seed: int = 7, n: int | None = None):
        self.rng = random.Random(seed)
        self.scenario = scenario
        self.speedup = speedup
        self.places = fleet_cfg["places"]
        self.routes = fleet_cfg["routes"]
        self.vehicles: list[SimVehicle] = []
        gfs = {g.id: g for g in load_geofences(config.GEOFENCES_FILE)}
        self.restricted_center = gfs["gf-restricted-cbd"].centroid() if "gf-restricted-cbd" in gfs else (12.9797, 77.5907)
        for v in fleet_cfg["vehicles"][: n or None]:
            path = [self.places[p] for p in self.routes[v["route"]]]
            sv = SimVehicle(v["vehicle_id"], v["powertrain"], v["model"], v["driver"], v["route"], path)
            sv.s = v.get("start_fraction", 0) * sv.length
            sv.tire_base = {w: TIRE_NOMINAL_KPA + self.rng.uniform(-12, 12) for w in ("fl", "fr", "rl", "rr")}
            sv.tires = dict(sv.tire_base)
            sv.brake_mm = self.rng.uniform(5.5, 11.0)
            sv.soc = self.rng.uniform(55, 95)
            sv.fuel = self.rng.uniform(35, 90)
            sv.odometer_km = self.rng.uniform(12_000, 160_000)
            sv.target_kph = self.rng.uniform(30, 48)
            sv.locate()
            self.vehicles.append(sv)
        self.by_id = {v.vehicle_id: v for v in self.vehicles}
        self.start = time.time()
        self.fired: set = set()

    # -------------------- scenario engine --------------------
    def _apply_scenario(self, elapsed: float):
        if self.scenario == "demo":
            for at, vid, action in DEMO_TIMELINE:
                if elapsed >= at and (at, vid) not in self.fired and vid in self.by_id:
                    self.fired.add((at, vid))
                    self._trigger(self.by_id[vid], action)
        elif self.scenario == "chaos" and self.rng.random() < 0.02:
            v = self.rng.choice(self.vehicles)
            self._trigger(v, self.rng.choice(["overheat", "tyre_leak", "misfire", "low_aux"]))

    def _trigger(self, v: SimVehicle, action: str):
        log.info("scenario: %s -> %s", v.vehicle_id, action)
        if action == "overheat":
            v.faults.add("overheat")
        elif action == "cooldown":
            v.faults.discard("overheat")
            v.faults.add("cooling")
        elif action == "tyre_leak":
            v.faults.add("tyre_leak")
        elif action == "misfire":
            v.dtc = ["P0300"]
        elif action == "low_aux":
            v.aux_v = 11.5
        elif action == "go_dark":
            v.dark_until = time.time() + 55
        elif action == "divert_restricted":
            c = list(self.restricted_center)
            v.set_path([[v.lat, v.lon], c, self.places["hebbal"], self.places["indiranagar"], self.places["mgroad"]], loop=True)
            v.target_kph = 52

    # -------------------- physics + CAN --------------------
    def step(self, v: SimVehicle, dt: float) -> dict | None:
        r = self.rng
        # speed: drift to target with noise, slow near waypoints, occasional stop
        v.target_kph = min(58, max(18, v.target_kph + r.uniform(-1.5, 1.5)))
        prev = v.speed_kph
        v.speed_kph += (v.target_kph - v.speed_kph) * 0.25 + r.uniform(-2, 2)
        if r.random() < 0.0012 * dt:  # rare harsh braking event
            v.speed_kph = max(0.0, v.speed_kph - 16)
        v.speed_kph = max(0.0, v.speed_kph)
        v.accel = (v.speed_kph - prev) / 3.6 / max(dt, 1e-3)
        dist = v.speed_kph / 3.6 * dt * self.speedup
        v.s += dist
        v.odometer_km += dist / 1000
        v.locate()

        # thermal
        if v.powertrain == "ICE":
            if "overheat" in v.faults:
                v.coolant = min(121.0, v.coolant + 1.1 * dt + r.uniform(-0.2, 0.3))
            elif "cooling" in v.faults:
                v.coolant = max(90.0, v.coolant - 1.6 * dt)
                if v.coolant <= 92:
                    v.faults.discard("cooling")
            else:
                v.coolant += (89 + v.speed_kph * 0.06 - v.coolant) * 0.1 + r.uniform(-0.4, 0.4)
            v.oil = (180 + v.speed_kph * 3.2 + r.uniform(-10, 10)) if "misfire" not in v.faults else v.oil
            v.fuel = max(3.0, v.fuel - 0.0009 * v.speed_kph * dt)
        else:
            v.pack_temp += (30 + v.speed_kph * 0.08 - v.pack_temp) * 0.05 + r.uniform(-0.15, 0.15)
            v.soc = max(1.0, v.soc - 0.0011 * v.speed_kph * dt)

        v.aux_v += (13.9 - v.aux_v) * (0.0 if v.aux_v < 12 else 0.1) + r.uniform(-0.03, 0.03)
        if "tyre_leak" in v.faults:
            v.tires["rl"] = max(380.0, v.tires["rl"] - 1.8 * dt)
        for w in v.tires:  # mean-reverting sensor noise around each wheel's cold-set pressure
            if not ("tyre_leak" in v.faults and w == "rl"):
                v.tires[w] += (v.tire_base[w] - v.tires[w]) * 0.15
            v.tires[w] += r.uniform(-0.8, 0.8)
        v.brake_mm = max(1.0, v.brake_mm - 0.00002 * v.speed_kph * dt)

        if v.dark_until and time.time() < v.dark_until:
            return None  # simulated cellular dead zone: no telemetry leaves the vehicle
        v.dark_until = 0.0
        v.seq += 1

        rpm = (0 if v.powertrain == "EV" else 750) + v.speed_kph * (38 if v.powertrain == "ICE" else 95) + r.uniform(-40, 40)
        if v.dtc and "P0300" in v.dtc:
            rpm += r.uniform(-250, 250)
        can = {
            "rpm": round(rpm),
            "aux_battery_v": round(v.aux_v, 2),
            "tire_pressure_kpa": {w: round(p, 1) for w, p in v.tires.items()},
            "brake_pad_mm": round(v.brake_mm, 2),
            "odometer_km": round(v.odometer_km, 2),
            "accel_long_mps2": round(v.accel, 2),
            "dtc": list(v.dtc),
        }
        if v.powertrain == "ICE":
            can.update({"engine_coolant_temp_c": round(v.coolant, 1), "oil_pressure_kpa": round(v.oil, 1), "fuel_level_pct": round(v.fuel, 1)})
        else:
            can.update({"battery_pack_temp_c": round(v.pack_temp, 1), "battery_soc_pct": round(v.soc, 1)})

        return {
            "schema": "fleet.telemetry.v1",
            "event_id": str(uuid.uuid4()),
            "vehicle_id": v.vehicle_id,
            "ts": int(time.time() * 1000),
            "seq": v.seq,
            "gps": {
                "lat": round(v.lat, 6),
                "lon": round(v.lon, 6),
                "speed_kph": round(v.speed_kph, 1),
                "heading_deg": round(v.heading, 1),
                "hdop": round(r.uniform(0.6, 1.4), 2),
                "sats": r.randint(9, 16),
            },
            "can": can,
            "meta": {"powertrain": v.powertrain, "model": v.model, "driver": v.driver, "route": v.route_name,
                     "source": "fleet-simulator", "synthetic": True},
        }

    def tick(self, dt: float) -> list[dict]:
        self._apply_scenario(time.time() - self.start)
        return [e for e in (self.step(v, dt) for v in self.vehicles) if e]


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------
class KafkaSink:
    def __init__(self):
        from fleethealth.kafka_io import ensure_topics, make_producer

        ensure_topics(config.ALL_TOPICS)
        self.p = make_producer()
        self.delivered = 0
        self.failed = 0

    def _cb(self, err, _msg):
        if err:
            self.failed += 1
            log.warning("delivery failed: %s", err)
        else:
            self.delivered += 1

    def send(self, e: dict):
        payload = json.dumps(e, separators=(",", ":")).encode()
        while True:
            try:
                self.p.produce(config.TOPIC_TRACKING, key=e["vehicle_id"].encode(), value=payload, on_delivery=self._cb)
                break
            except BufferError:
                self.p.poll(0.1)
        self.p.poll(0)

    def close(self):
        self.p.flush(10)


class HttpSink:
    """POST to a Condense HTTP/HTTPS input connector, which writes into `fleet-tracking`."""

    def __init__(self):
        import httpx

        self.url = os.environ["INGEST_HTTP_URL"]
        headers = {"Content-Type": "application/json"}
        if os.getenv("INGEST_HTTP_TOKEN"):
            headers["Authorization"] = f"Bearer {os.environ['INGEST_HTTP_TOKEN']}"
        self.c = httpx.Client(headers=headers, timeout=5)
        self.delivered = self.failed = 0

    def send(self, e: dict):
        try:
            r = self.c.post(self.url, content=json.dumps(e))
            r.raise_for_status()
            self.delivered += 1
        except Exception as ex:
            self.failed += 1
            log.warning("http ingest failed: %s", ex)

    def close(self):
        self.c.close()


class StdoutSink:
    delivered = failed = 0

    def send(self, e: dict):
        sys.stdout.write(json.dumps(e) + "\n")
        self.delivered += 1

    def close(self):
        sys.stdout.flush()


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sink", default=os.getenv("SIM_SINK", "kafka"), choices=["kafka", "http", "stdout"])
    ap.add_argument("--scenario", default=os.getenv("SIM_SCENARIO", "demo"), choices=["demo", "calm", "chaos"])
    ap.add_argument("--rate", type=float, default=float(os.getenv("SIM_RATE_HZ", "1")), help="events per second per vehicle")
    ap.add_argument("--speedup", type=float, default=float(os.getenv("SIM_SPEEDUP", "6")), help="map movement time-compression")
    ap.add_argument("--vehicles", type=int, default=int(os.getenv("SIM_VEHICLES", "12")))
    ap.add_argument("--duration", type=float, default=float(os.getenv("SIM_DURATION_S", "0")), help="seconds, 0 = forever")
    ap.add_argument("--seed", type=int, default=int(os.getenv("SIM_SEED", "7")))
    a = ap.parse_args(argv)
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    fleet_cfg = json.loads(config.FLEET_FILE.read_text())
    sim = FleetSimulator(fleet_cfg, a.scenario, a.speedup, a.seed, a.vehicles)
    sink = {"kafka": KafkaSink, "http": HttpSink, "stdout": StdoutSink}[a.sink]()
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    log.info("simulating %d vehicles -> %s (%s) scenario=%s rate=%.1fHz", len(sim.vehicles), a.sink,
             config.TOPIC_TRACKING, a.scenario, a.rate)
    period = 1.0 / a.rate
    last = time.time()
    last_log = last
    sent = 0
    while running:
        now = time.time()
        for e in sim.tick(now - last):
            sink.send(e)
            sent += 1
        last = now
        if now - last_log >= 10:
            log.info("sent=%d delivered=%d failed=%d elapsed=%.0fs", sent, sink.delivered, sink.failed, now - sim.start)
            last_log = now
        if a.duration and now - sim.start >= a.duration:
            break
        time.sleep(max(0.0, period - (time.time() - now)))
    sink.close()
    log.info("done: sent=%d delivered=%d failed=%d", sent, sink.delivered, sink.failed)


if __name__ == "__main__":
    main()
