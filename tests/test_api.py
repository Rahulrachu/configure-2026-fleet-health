"""Alerts API: projection of Kafka records, REST endpoints, SSE stream, dashboard assets."""
import time

from fastapi.testclient import TestClient

import alerts_api
from fleethealth import config


def snapshot(vid, score=91.0, status="healthy", ts=None):
    ts = ts or int(time.time() * 1000) - 20
    return {"schema": "fleet.health.v1", "kind": "snapshot", "vehicle_id": vid, "ts": ts + 5, "event_ts": ts,
            "score": score, "raw_score": score, "status": status,
            "components": {"thermal": 100, "electrical": 100, "tyres": 100, "brakes": 100, "diagnostics": 100, "driving": 100},
            "position": {"lat": 12.97, "lon": 77.6, "speed_kph": 32, "heading_deg": 10}, "signals": {}, "active_alerts": [],
            "zones": [], "predictions": {}, "meta": {"powertrain": "EV", "driver": "D", "model": "M"},
            "pipeline": {"event_to_transform_ms": 7}}


def alert(vid, typ="ENGINE_OVERHEAT", sev="critical", cat="health", aid="a-1", state="open"):
    return {"schema": "fleet.alert.v1", "kind": "alert", "alert_id": aid, "vehicle_id": vid, "ts": int(time.time() * 1000),
            "type": typ, "category": cat, "severity": sev, "state": state, "title": "T", "message": "M"}


def fresh():
    alerts_api.STATE = st = alerts_api.FleetState()
    return st


def test_projection_and_endpoints():
    st = fresh()
    st.ingest(config.TOPIC_TRACKING, {"vehicle_id": "V1", "ts": 1})
    st.ingest(config.TOPIC_HEALTH, snapshot("V1", 91))
    st.ingest(config.TOPIC_HEALTH, snapshot("V2", 42, "critical"))
    st.ingest(config.TOPIC_HEALTH, alert("V2"))
    st.ingest(config.TOPIC_GEOFENCE, alert("V1", "GEOFENCE_BREACH", cat="geofence", aid="g-1"))
    c = TestClient(alerts_api.app)
    assert c.get("/healthz").json()["status"] == "ok"
    fleet = c.get("/api/fleet").json()["vehicles"]
    assert {v["vehicle_id"] for v in fleet} == {"V1", "V2"}
    s = c.get("/api/stats").json()
    assert s["topics"] == {"tracking": config.TOPIC_TRACKING, "health": config.TOPIC_HEALTH, "geofence": config.TOPIC_GEOFENCE}
    assert s["fleet"]["by_status"]["critical"] == 1 and s["fleet"]["avg_health"] == 66.5
    assert s["totals"][config.TOPIC_GEOFENCE] == 1
    assert s["latency_ms"]["e2e_p50"] is not None and s["latency_ms"]["transform_p50"] == 7
    assert c.get("/api/alerts?category=geofence").json()["count"] == 1
    assert c.post("/api/alerts/a-1/ack").json()["acknowledged"] is True
    assert c.post("/api/alerts/nope/ack").status_code == 404
    v = c.get("/api/vehicles/V2").json()
    assert v["score"] == 42 and v["history"] and v["alerts"][0]["type"] == "ENGINE_OVERHEAT"
    assert c.get("/api/vehicles/NOPE").status_code == 404
    assert len(c.get("/api/geofences").json()["geofences"]) >= 4


def test_out_of_order_snapshot_ignored():
    st = fresh()
    now = int(time.time() * 1000)
    st.ingest(config.TOPIC_HEALTH, snapshot("V1", 90, ts=now))
    st.ingest(config.TOPIC_HEALTH, snapshot("V1", 10, "critical", ts=now - 5000))
    assert st.vehicles["V1"]["score"] == 90


def test_telemetry_lost_marks_offline_and_resolve_restores():
    st = fresh()
    st.ingest(config.TOPIC_HEALTH, snapshot("V1"))
    st.ingest(config.TOPIC_HEALTH, alert("V1", "TELEMETRY_LOST", cat="connectivity", aid="l-1"))
    assert st.vehicles["V1"]["online"] is False
    r = alert("V1", "TELEMETRY_LOST", sev="resolved", cat="connectivity", aid="l-2", state="resolved")
    r["resolves"] = "l-1"
    st.ingest(config.TOPIC_HEALTH, r)
    assert st.vehicles["V1"]["online"] is True
    assert st.alert_index["l-1"]["resolved_ts"]


def test_sse_stream_sends_init():
    st = fresh()
    st.ingest(config.TOPIC_HEALTH, snapshot("V1"))
    gen = alerts_api.stream.__wrapped__ if hasattr(alerts_api.stream, "__wrapped__") else None
    import asyncio

    async def first_chunk():
        resp = await alerts_api.stream(interval_ms=100)
        it = resp.body_iterator
        return await it.__anext__()

    chunk = asyncio.run(first_chunk())
    assert chunk.startswith("event: init") and '"vehicle_id":"V1"' in chunk and '"geofences"' in chunk


def test_dashboard_assets_served():
    c = TestClient(alerts_api.app)
    html = c.get("/").text
    for ref in ("/static/styles.css", "/static/app.js", "/static/vendor/leaflet/leaflet.js", "/static/favicon.svg"):
        assert ref in html
        assert c.get(ref).status_code == 200, ref
    js = c.get("/static/app.js").text
    for el_id in ("vehicle-list", "alert-list", "kpi-health", "lat-p50", "drawer", "rate-tracking", "rate-health", "rate-geofence"):
        assert f'id="{el_id}"' in html, el_id
    assert "/api/stream" in js
