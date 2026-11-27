#!/usr/bin/env python3
"""Fleet Health alerts API + live dashboard server.

Consumes all three pipeline topics in real time:
  fleet-tracking   -> ingest rate (proves raw data is flowing)
  vehicle-health   -> per-vehicle health snapshots + health/connectivity alerts
  geofence-alerts  -> geofence alerts

Serves
  GET  /                      live dashboard (map, health, alerts feed)
  GET  /api/stream            Server-Sent Events: vehicles, alerts, stats (push, ~2 Hz)
  GET  /api/fleet             current state of every vehicle
  GET  /api/vehicles/{id}     one vehicle incl. score history
  GET  /api/alerts            alert feed (?severity=&category=&vehicle_id=&state=&limit=)
  POST /api/alerts/{id}/ack   acknowledge an alert
  GET  /api/geofences         geofence polygons
  GET  /api/stats             throughput, latency, fleet KPIs
  GET  /healthz               liveness + Kafka freshness

Run: uvicorn alerts_api:app --host 0.0.0.0 --port 8000   (or: python alerts_api.py)
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from fleethealth import config
from fleethealth.geo import load_geofences

log = logging.getLogger("alerts_api")
DASHBOARD_DIR = config.ROOT / "dashboard"
MAX_ALERTS = int(os.getenv("API_MAX_ALERTS", "500"))
TRAIL_POINTS = int(os.getenv("API_TRAIL_POINTS", "40"))


def _pct(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    i = min(len(sorted_vals) - 1, max(0, round(p / 100 * (len(sorted_vals) - 1))))
    return round(sorted_vals[i], 1)


class FleetState:
    """In-memory projection of the Kafka streams. Thread-safe; `ingest()` is the only writer."""

    def __init__(self):
        self.lock = threading.RLock()
        self.version = 0
        self.vehicles: dict[str, dict] = {}
        self.alerts: deque = deque(maxlen=MAX_ALERTS)
        self.alert_index: dict[str, dict] = {}
        self.alert_seq = 0
        self.rate_windows = {t: deque() for t in config.ALL_TOPICS}
        self.totals = {t: 0 for t in config.ALL_TOPICS}
        self.e2e_ms: deque = deque(maxlen=600)
        self.transform_ms: deque = deque(maxlen=600)
        self.last_msg_wall = 0.0
        self.started = time.time()
        self.kafka_error: str | None = None

    # ------------------------------------------------------------------ write
    def ingest(self, topic: str, rec: dict, recv_ms: int | None = None) -> None:
        recv_ms = recv_ms or int(time.time() * 1000)
        probe = str(rec.get("vehicle_id", "")).startswith("E2E-")  # scripts/e2e_check.py probes
        with self.lock:
            now = recv_ms / 1000
            self.last_msg_wall = now
            if topic in self.rate_windows:
                self.rate_windows[topic].append(now)
                self.totals[topic] += 1
            if probe:
                return
            kind = rec.get("kind")
            if topic == config.TOPIC_TRACKING:
                vid = rec.get("vehicle_id")
                if vid:
                    v = self._vehicle(vid)
                    v["last_telemetry_ts"] = rec.get("ts")
                return
            if kind == "snapshot":
                self._snapshot(rec, recv_ms)
            elif kind == "alert":
                self._alert(rec)

    def _vehicle(self, vid: str) -> dict:
        v = self.vehicles.get(vid)
        if v is None:
            v = self.vehicles[vid] = {"vehicle_id": vid, "trail": deque(maxlen=TRAIL_POINTS),
                                      "history": deque(maxlen=180), "ver": 0, "online": True}
        return v

    def _snapshot(self, s: dict, recv_ms: int) -> None:
        v = self._vehicle(s["vehicle_id"])
        if s.get("event_ts", 0) < v.get("event_ts", 0):
            return  # stale / out-of-order
        pos = s.get("position") or {}
        v.update({
            "score": s.get("score"), "raw_score": s.get("raw_score"), "status": s.get("status"),
            "components": s.get("components", {}), "signals": s.get("signals", {}),
            "position": pos, "active_alerts": s.get("active_alerts", []), "zones": s.get("zones", []),
            "predictions": s.get("predictions", {}), "meta": s.get("meta", {}),
            "event_ts": s.get("event_ts"), "updated_ms": recv_ms, "online": True,
        })
        if pos.get("lat") is not None:
            v["trail"].append([round(pos["lat"], 5), round(pos["lon"], 5)])
        v["history"].append([s.get("event_ts"), s.get("score")])
        self.version += 1
        v["ver"] = self.version
        if s.get("event_ts"):
            self.e2e_ms.append(max(0, recv_ms - int(s["event_ts"])))
        tms = (s.get("pipeline") or {}).get("event_to_transform_ms")
        if tms is not None:
            self.transform_ms.append(tms)

    def _alert(self, a: dict) -> None:
        a = dict(a)
        self.alert_seq += 1
        a["seq"] = self.alert_seq
        a.setdefault("acknowledged", False)
        a.setdefault("alert_id", str(uuid.uuid4()))
        if a.get("state") == "resolved" and a.get("resolves") in self.alert_index:
            self.alert_index[a["resolves"]]["resolved_ts"] = a.get("ts")
        self.alerts.appendleft(a)
        self.alert_index[a["alert_id"]] = a
        if len(self.alert_index) > MAX_ALERTS * 2:  # keep index bounded
            keep = {x["alert_id"] for x in self.alerts}
            self.alert_index = {k: v for k, v in self.alert_index.items() if k in keep}
        vid = a.get("vehicle_id")
        if vid:
            v = self._vehicle(vid)
            if a.get("type") == "TELEMETRY_LOST":
                v["online"] = a.get("state") != "open"
            self.version += 1
            v["ver"] = self.version

    def ack(self, alert_id: str) -> dict | None:
        with self.lock:
            a = self.alert_index.get(alert_id)
            if a:
                a["acknowledged"] = True
                a["ack_ts"] = int(time.time() * 1000)
                self.alert_seq += 1
                a["seq"] = self.alert_seq
            return a

    # ------------------------------------------------------------------ read
    @staticmethod
    def public_vehicle(v: dict, history: bool = False) -> dict:
        out = {k: val for k, val in v.items() if k not in ("trail", "history")}
        out["trail"] = list(v["trail"])
        if history:
            out["history"] = list(v["history"])
        return out

    def fleet(self, since_ver: int = 0) -> list[dict]:
        with self.lock:
            return [self.public_vehicle(v) for v in self.vehicles.values() if v["ver"] > since_ver and v.get("score") is not None]

    def alerts_since(self, seq: int) -> list[dict]:
        with self.lock:
            return [a for a in self.alerts if a["seq"] > seq][::-1]

    def stats(self) -> dict:
        with self.lock:
            now = time.time()
            rates = {}
            for t, w in self.rate_windows.items():
                while w and now - w[0] > 10:
                    w.popleft()
                rates[t] = round(len(w) / 10, 1)
            scored = [v for v in self.vehicles.values() if v.get("score") is not None]
            online = [v for v in scored if v.get("online") and now * 1000 - (v.get("updated_ms") or 0) < 30_000]
            open_alerts = self._open_alerts()
            e2e = sorted(self.e2e_ms)
            tr = sorted(self.transform_ms)
            recent = [a for a in self.alerts if a.get("state") == "open" and now * 1000 - (a.get("ts") or 0) < 15 * 60_000]
            return {
                "topics": {"tracking": config.TOPIC_TRACKING, "health": config.TOPIC_HEALTH, "geofence": config.TOPIC_GEOFENCE},
                "rates_per_s": rates,
                "totals": dict(self.totals),
                "latency_ms": {"e2e_p50": _pct(e2e, 50), "e2e_p95": _pct(e2e, 95),
                               "transform_p50": _pct(tr, 50), "transform_p95": _pct(tr, 95)},
                "fleet": {
                    "vehicles": len(scored),
                    "online": len(online),
                    "avg_health": round(sum(v["score"] for v in scored) / len(scored), 1) if scored else None,
                    "by_status": {s: sum(1 for v in scored if v.get("status") == s) for s in ("healthy", "watch", "critical")},
                    "open_alerts": len(open_alerts),
                    "open_critical": sum(1 for a in open_alerts if a.get("severity") == "critical"),
                    "alerts_15min": {s: sum(1 for a in recent if a.get("severity") == s) for s in ("critical", "warning", "info")},
                },
                "kafka": {"live": now - self.last_msg_wall < 10 if self.last_msg_wall else False,
                          "last_message_age_s": round(now - self.last_msg_wall, 1) if self.last_msg_wall else None,
                          "error": self.kafka_error},
                "uptime_s": round(now - self.started),
                "server_ts": int(now * 1000),
            }

    def _open_alerts(self) -> list[dict]:
        out = []
        for v in self.vehicles.values():
            for rule in v.get("active_alerts", []):
                sev = "critical"
                for a in self.alerts:
                    if a.get("vehicle_id") == v["vehicle_id"] and a.get("type") == rule and a.get("state") == "open":
                        sev = a.get("severity", "warning")
                        break
                out.append({"vehicle_id": v["vehicle_id"], "type": rule, "severity": sev})
            if not v.get("online", True):
                out.append({"vehicle_id": v["vehicle_id"], "type": "TELEMETRY_LOST", "severity": "critical"})
        return out


STATE = FleetState()
GEOFENCES = load_geofences(config.GEOFENCES_FILE)


# --------------------------------------------------------------------------- Kafka consumer thread
def _consume_forever(stop: threading.Event) -> None:
    from fleethealth.kafka_io import make_consumer

    group = os.getenv("API_GROUP_ID") or f"fleet-health-api-{uuid.uuid4().hex[:8]}"
    while not stop.is_set():
        try:
            c = make_consumer(group, list(config.ALL_TOPICS), os.getenv("API_OFFSET_RESET", "latest"))
            log.info("api consuming %s (group %s)", ", ".join(config.ALL_TOPICS), group)
            STATE.kafka_error = None
            while not stop.is_set():
                msg = c.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    STATE.kafka_error = str(msg.error())
                    continue
                try:
                    STATE.ingest(msg.topic(), json.loads(msg.value()))
                except Exception as e:  # never let one bad record kill the feed
                    log.debug("bad record on %s: %s", msg.topic(), e)
            c.close()
        except Exception as e:  # pragma: no cover - network dependent
            STATE.kafka_error = str(e)
            log.warning("kafka consumer error, retrying in 3s: %s", e)
            stop.wait(3)


_stop = threading.Event()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if os.getenv("API_DISABLE_KAFKA") != "1":  # tests only
        threading.Thread(target=_consume_forever, args=(_stop,), daemon=True).start()
    yield
    _stop.set()


app = FastAPI(title="Fleet Health API", version="1.0.0", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/healthz")
def healthz():
    s = STATE.stats()
    return {"status": "ok", "kafka_live": s["kafka"]["live"], "topics": s["topics"], "vehicles": s["fleet"]["vehicles"]}


@app.get("/api/fleet")
def fleet():
    return {"vehicles": STATE.fleet(), "version": STATE.version}


@app.get("/api/vehicles/{vehicle_id}")
def vehicle(vehicle_id: str):
    with STATE.lock:
        v = STATE.vehicles.get(vehicle_id)
        if not v:
            raise HTTPException(404, f"unknown vehicle {vehicle_id}")
        out = STATE.public_vehicle(v, history=True)
    out["alerts"] = [a for a in list(STATE.alerts) if a.get("vehicle_id") == vehicle_id][:50]
    return out


@app.get("/api/alerts")
def alerts(severity: str | None = None, category: str | None = None, vehicle_id: str | None = None,
           state: str | None = None, limit: int = Query(100, ge=1, le=MAX_ALERTS)):
    with STATE.lock:
        items = list(STATE.alerts)
    if severity:
        items = [a for a in items if a.get("severity") == severity]
    if category:
        items = [a for a in items if a.get("category") == category]
    if vehicle_id:
        items = [a for a in items if a.get("vehicle_id") == vehicle_id]
    if state:
        items = [a for a in items if a.get("state") == state]
    return {"alerts": items[:limit], "count": len(items)}


@app.post("/api/alerts/{alert_id}/ack")
def ack(alert_id: str):
    a = STATE.ack(alert_id)
    if not a:
        raise HTTPException(404, "alert not found")
    return a


@app.get("/api/geofences")
def geofences():
    return {"geofences": [{"id": g.id, "name": g.name, "kind": g.kind, "polygon": g.polygon,
                           "speed_limit_kph": g.speed_limit_kph, "severity": g.severity} for g in GEOFENCES]}


@app.get("/api/stats")
def stats():
    return STATE.stats()


@app.get("/api/stream")
async def stream(interval_ms: int = Query(500, ge=100, le=5000)):
    async def gen():
        ver, seq, last_stats = 0, 0, 0.0
        # initial burst: full state + recent alerts
        init_alerts = STATE.alerts_since(0)[-60:]
        yield _sse("init", {"vehicles": STATE.fleet(), "alerts": init_alerts, "stats": STATE.stats(),
                            "geofences": geofences()["geofences"]})
        ver, seq = STATE.version, STATE.alert_seq
        while True:
            await asyncio.sleep(interval_ms / 1000)
            vs = STATE.fleet(ver)
            if vs:
                ver = max(v["ver"] for v in vs)
                yield _sse("vehicles", vs)
            al = STATE.alerts_since(seq)
            if al:
                seq = max(a["seq"] for a in al)
                yield _sse("alerts", al)
            if time.time() - last_stats >= 1:
                last_stats = time.time()
                yield _sse("stats", STATE.stats())
            else:
                yield ": keep-alive\n\n"

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})


def _sse(event: str, data) -> str:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


@app.get("/api/config")
def api_config():
    return {"topics": {"tracking": config.TOPIC_TRACKING, "health": config.TOPIC_HEALTH, "geofence": config.TOPIC_GEOFENCE}}


app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR)), name="static")


@app.get("/")
def index():
    return FileResponse(Path(DASHBOARD_DIR) / "index.html")


if __name__ == "__main__":
    import uvicorn

    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    uvicorn.run(app, host=os.getenv("API_HOST", "0.0.0.0"), port=int(os.getenv("API_PORT", "8000")), log_level="warning")
