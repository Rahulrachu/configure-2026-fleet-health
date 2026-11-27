"""Unit tests for the transform: scoring, alert lifecycle, prediction, geofencing, watchdog."""
import copy

import pytest

from fleethealth import config
from fleethealth.geo import Geofence, load_geofences, point_in_polygon
from transform import FleetHealthTransform, score_components, status_for, weighted_score


class Clock:
    def __init__(self, t=1_800_000_000.0):
        self.t = t

    def __call__(self):
        return self.t

    def tick(self, s=1.0):
        self.t += s


BASE = {
    "schema": "fleet.telemetry.v1",
    "event_id": "e-1",
    "vehicle_id": "KA01-FH-9001",
    "ts": 0,
    "seq": 1,
    "gps": {"lat": 12.90, "lon": 77.50, "speed_kph": 30.0, "heading_deg": 90},
    "can": {
        "rpm": 1900, "engine_coolant_temp_c": 90.0, "oil_pressure_kpa": 300.0, "fuel_level_pct": 60.0,
        "aux_battery_v": 13.9, "tire_pressure_kpa": {"fl": 620, "fr": 620, "rl": 620, "rr": 620},
        "brake_pad_mm": 9.0, "odometer_km": 1000.0, "accel_long_mps2": 0.1, "dtc": [],
    },
    "meta": {"powertrain": "ICE", "model": "Test", "driver": "Test Driver", "route": "R-TEST", "synthetic": True},
}


def ev(clock, **can):
    t = copy.deepcopy(BASE)
    t["ts"] = int(clock() * 1000)
    t["can"].update(can)
    return t


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def engine(clock):
    return FleetHealthTransform(load_geofences(config.GEOFENCES_FILE), clock=clock)


def alerts(out, typ=None):
    return [r for _, _, r in out if r["kind"] == "alert" and (typ is None or r["type"] == typ)]


def test_healthy_vehicle_scores_100_and_emits_snapshot(engine):
    out = engine.process(ev(engine.clock))
    snaps = [r for topic, _, r in out if r["kind"] == "snapshot"]
    assert len(snaps) == 1
    s = snaps[0]
    assert s["score"] == 100.0 and s["status"] == "healthy"
    assert set(s["components"]) == {"thermal", "electrical", "tyres", "brakes", "diagnostics", "driving"}
    assert out[-1][0] == config.TOPIC_HEALTH
    assert not alerts(out)


def test_component_scoring_degrades_monotonically():
    good = score_components(BASE)
    hot = score_components({**BASE, "can": {**BASE["can"], "engine_coolant_temp_c": 112}})
    hotter = score_components({**BASE, "can": {**BASE["can"], "engine_coolant_temp_c": 118}})
    assert good["thermal"] > hot["thermal"] > hotter["thermal"]
    assert weighted_score(hotter) < 60  # one failing subsystem drags the vehicle to critical
    assert status_for(85) == "healthy" and status_for(70) == "watch" and status_for(40) == "critical"


def test_overheat_is_debounced_then_fires_once_then_resolves(engine, clock):
    out1 = engine.process(ev(clock, engine_coolant_temp_c=113))
    assert not alerts(out1, "ENGINE_OVERHEAT")  # debounce: 1 sample is not enough
    clock.tick()
    out2 = engine.process(ev(clock, engine_coolant_temp_c=114))
    a = alerts(out2, "ENGINE_OVERHEAT")
    assert len(a) == 1 and a[0]["severity"] == "critical"
    assert a[0]["state"] == "open" and a[0]["category"] == "health"
    clock.tick()
    assert not alerts(engine.process(ev(clock, engine_coolant_temp_c=115)), "ENGINE_OVERHEAT")  # no duplicates
    # recovery needs 2 clear samples (hysteresis)
    clock.tick()
    assert not alerts(engine.process(ev(clock, engine_coolant_temp_c=95)), "ENGINE_OVERHEAT")
    clock.tick()
    res = alerts(engine.process(ev(clock, engine_coolant_temp_c=94)), "ENGINE_OVERHEAT")
    assert len(res) == 1 and res[0]["state"] == "resolved" and res[0]["resolves"] == a[0]["alert_id"]


def test_health_degraded_composite_alert(engine, clock):
    for i in range(6):
        out = engine.process(ev(clock, engine_coolant_temp_c=119))
        clock.tick()
    assert any(r["type"] == "HEALTH_DEGRADED" for r in engine.vehicles["KA01-FH-9001"].open_alerts.values())


def test_tyre_warning_escalates_to_critical(engine, clock):
    for p in (480, 478):
        out = engine.process(ev(clock, tire_pressure_kpa={"fl": 620, "fr": 620, "rl": p, "rr": 620}))
        clock.tick()
    assert alerts(out, "TIRE_PRESSURE_LOW")[0]["severity"] == "warning"
    out = engine.process(ev(clock, tire_pressure_kpa={"fl": 620, "fr": 620, "rl": 420, "rr": 620}))
    esc = alerts(out, "TIRE_PRESSURE_LOW")
    assert esc and esc[0]["severity"] == "critical" and esc[0]["escalated"] is True


def test_predictive_tyre_failure_from_trend(engine, clock):
    found = []
    p = 560.0
    for _ in range(40):
        out = engine.process(ev(clock, tire_pressure_kpa={"fl": 620, "fr": 620, "rl": p, "rr": 620}))
        found += alerts(out, "PREDICT_TIRE_FAILURE")
        p -= 1.5
        clock.tick()
    assert found and 0 < found[0]["eta_min"] <= 15
    assert found[0]["category"] == "predictive"


def test_no_predictive_false_positive_on_noise(engine, clock):
    import random

    r = random.Random(1)
    found = []
    for _ in range(120):
        out = engine.process(ev(clock, engine_coolant_temp_c=90 + r.uniform(-1, 1),
                                tire_pressure_kpa={w: 620 + r.uniform(-3, 3) for w in ("fl", "fr", "rl", "rr")}))
        found += [a for a in alerts(out) if a["type"].startswith("PREDICT")]
        clock.tick()
    assert not found


def test_critical_dtc_moves_vehicle_out_of_healthy(engine, clock):
    for _ in range(3):
        out = engine.process(ev(clock, dtc=["P0300"]))
        clock.tick()
    snap = [r for _, _, r in out if r["kind"] == "snapshot"][0]
    assert snap["status"] != "healthy"
    assert "DTC_ACTIVE" in snap["active_alerts"]


def test_harsh_braking_is_instant_event(engine, clock):
    out = engine.process(ev(clock, accel_long_mps2=-4.6))
    assert len(alerts(out, "HARSH_BRAKING")) == 1


def test_geofence_breach_and_exit_go_to_geofence_topic(engine, clock):
    gf = next(g for g in engine.geofences if g.kind == "restricted")
    lat, lon = gf.centroid()
    t = ev(clock)
    t["gps"].update(lat=lat, lon=lon, speed_kph=40)
    out = engine.process(t)
    breach = [(topic, r) for topic, _, r in out if r.get("type") == "GEOFENCE_BREACH"]
    assert len(breach) == 1
    assert breach[0][0] == config.TOPIC_GEOFENCE
    assert breach[0][1]["severity"] == "critical" and breach[0][1]["geofence"]["id"] == gf.id
    clock.tick(14)
    t2 = ev(clock)
    out = engine.process(t2)  # back outside
    ex = [r for _, _, r in out if r.get("type") == "GEOFENCE_EXIT"]
    assert ex and ex[0]["dwell_s"] == 14


def test_zone_speeding(engine, clock):
    gf = next(g for g in engine.geofences if g.kind == "speed_zone")
    lat, lon = gf.centroid()
    found = []
    for _ in range(3):
        t = ev(clock)
        t["gps"].update(lat=lat, lon=lon, speed_kph=48)
        found += alerts(engine.process(t), "ZONE_SPEEDING")
        clock.tick()
    assert len(found) == 1 and found[0]["threshold"] == gf.speed_limit_kph


def test_watchdog_lost_and_restored(engine, clock):
    engine.process(ev(clock))
    clock.tick(25)
    lost = engine.watchdog()
    assert len(lost) == 1 and lost[0][2]["type"] == "TELEMETRY_LOST" and lost[0][2]["severity"] == "critical"
    assert engine.watchdog() == []  # only once
    out = engine.process(ev(clock))
    restored = alerts(out, "TELEMETRY_LOST")
    assert restored and restored[0]["state"] == "resolved"


def test_invalid_and_out_of_order_events_are_dropped(engine, clock):
    assert engine.process({"vehicle_id": "x"}) == []
    assert engine.process({"vehicle_id": "x", "ts": 1, "gps": {"lat": 200, "lon": 0}}) == []
    t1 = ev(clock)
    engine.process(t1)
    old = copy.deepcopy(t1)
    old["ts"] -= 5000
    assert engine.process(old) == []
    assert engine.stats["invalid"] == 3


def test_ev_powertrain_rules(engine, clock):
    t = ev(clock)
    t["meta"]["powertrain"] = "EV"
    for k in ("engine_coolant_temp_c", "oil_pressure_kpa", "fuel_level_pct"):
        t["can"].pop(k)
    t["can"].update(battery_pack_temp_c=56, battery_soc_pct=10)
    engine.process(t)
    clock.tick()
    t["ts"] = int(clock() * 1000)
    out = engine.process(t)
    types = {a["type"] for a in alerts(out)}
    assert {"PACK_OVERTEMP", "LOW_SOC"} <= types


def test_point_in_polygon_basic():
    sq = [[0, 0], [0, 1], [1, 1], [1, 0]]
    assert point_in_polygon(0.5, 0.5, sq)
    assert not point_in_polygon(1.5, 0.5, sq)
    g = Geofence("g", "G", "depot", sq)
    assert g.contains(0.2, 0.8) and g.centroid() == (0.5, 0.5)


def test_connector_envelopes_are_unwrapped(engine, clock):
    import json as _j

    wrappers = [lambda t: {"data": t}, lambda t: {"payload": _j.dumps(t)}, lambda t: _j.dumps({"value": t})]
    for wrap in wrappers:
        clock.tick()
        out = engine.process(wrap(ev(clock)))
        assert any(r["kind"] == "snapshot" for _, _, r in out)
