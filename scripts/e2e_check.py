#!/usr/bin/env python3
"""End-to-end pipeline check against a LIVE Kafka (local or Condense).

Produces synthetic probe telemetry to fleet-tracking and verifies the running
transform publishes the expected records to vehicle-health and geofence-alerts.
Prints PASS/FAIL with measured latency. Requires transform.py to be running.

  python scripts/e2e_check.py
"""
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fleethealth import config  # noqa: E402
from fleethealth.geo import load_geofences  # noqa: E402
from fleethealth.kafka_io import make_consumer, make_producer, produce_json  # noqa: E402

# "E2E-" vehicles are ignored by the dashboard and the telemetry-loss watchdog, so probes never pollute a demo.
VID = f"E2E-{uuid.uuid4().hex[:6].upper()}"


def probe(seq, lat, lon, coolant):
    return {"schema": "fleet.telemetry.v1", "event_id": str(uuid.uuid4()), "vehicle_id": VID, "ts": int(time.time() * 1000),
            "seq": seq, "gps": {"lat": lat, "lon": lon, "speed_kph": 35.0, "heading_deg": 0},
            "can": {"rpm": 1800, "engine_coolant_temp_c": coolant, "oil_pressure_kpa": 300, "fuel_level_pct": 50,
                    "aux_battery_v": 13.9, "tire_pressure_kpa": {"fl": 620, "fr": 620, "rl": 620, "rr": 620},
                    "brake_pad_mm": 9, "odometer_km": 1, "accel_long_mps2": 0, "dtc": []},
            "meta": {"powertrain": "ICE", "model": "E2E probe", "driver": "e2e", "route": "probe", "synthetic": True}}


def main():
    restricted = next(g for g in load_geofences(config.GEOFENCES_FILE) if g.kind == "restricted")
    lat, lon = restricted.centroid()
    p = make_producer()
    p.list_topics(timeout=10)  # warm up connection + idempotent producer id before timing anything
    c = make_consumer(f"fleet-health-e2e-{uuid.uuid4().hex[:6]}", [config.TOPIC_HEALTH, config.TOPIC_GEOFENCE], "latest")
    t_end = time.time() + 10
    while not c.assignment() and time.time() < t_end:  # wait for partition assignment
        c.poll(0.2)
    sent_at = time.time()
    for i, (la, lo, temp) in enumerate([(12.90, 77.50, 90), (12.90, 77.50, 115), (lat, lon, 116)]):
        produce_json(p, config.TOPIC_TRACKING, VID, probe(i + 1, la, lo, temp))
        p.flush(5)
        time.sleep(0.3)
    need = {"snapshot": False, "ENGINE_OVERHEAT": False, "GEOFENCE_BREACH": False}
    first_latency = None
    deadline = time.time() + 30
    while time.time() < deadline and not all(need.values()):
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        r = json.loads(m.value())
        if r.get("vehicle_id") != VID:
            continue
        if first_latency is None and r.get("kind") == "snapshot":
            first_latency = r["ts"] - r["event_ts"]  # event time at "vehicle" -> transform output
        if r.get("kind") == "snapshot" and m.topic() == config.TOPIC_HEALTH:
            need["snapshot"] = True
        if r.get("type") == "ENGINE_OVERHEAT" and m.topic() == config.TOPIC_HEALTH:
            need["ENGINE_OVERHEAT"] = True
        if r.get("type") == "GEOFENCE_BREACH" and m.topic() == config.TOPIC_GEOFENCE:
            need["GEOFENCE_BREACH"] = True
    c.close()
    for k, v in need.items():
        print(f"  {'✓' if v else '✗'} {k}")
    if all(need.values()):
        print(f"PASS  {config.TOPIC_TRACKING} -> transform -> {config.TOPIC_HEALTH} + {config.TOPIC_GEOFENCE}"
              f"  (event -> transform output {first_latency:.0f} ms)")
        return 0
    print("FAIL  is transform.py running and connected to the same Kafka?")
    return 1


if __name__ == "__main__":
    sys.exit(main())
