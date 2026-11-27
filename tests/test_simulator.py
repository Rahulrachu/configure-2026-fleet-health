"""Simulator produces schema-valid telemetry and the scripted demo incidents."""
import json

from fleethealth import config
from fleet_simulator import DEMO_TIMELINE, FleetSimulator
from transform import FleetHealthTransform


def make(scenario="demo"):
    return FleetSimulator(json.loads(config.FLEET_FILE.read_text()), scenario=scenario, speedup=6, seed=7)


def test_events_are_schema_valid_and_synthetic():
    sim = make()
    evs = sim.tick(1.0)
    assert len(evs) == 12
    for e in evs:
        assert FleetHealthTransform.validate(e) is None
        assert e["schema"] == "fleet.telemetry.v1" and e["meta"]["synthetic"] is True
        assert 12.7 < e["gps"]["lat"] < 13.3 and 77.4 < e["gps"]["lon"] < 77.9  # Bengaluru
        assert set(e["can"]["tire_pressure_kpa"]) == {"fl", "fr", "rl", "rr"}
        pt = e["meta"]["powertrain"]
        assert ("engine_coolant_temp_c" in e["can"]) == (pt == "ICE")
        assert ("battery_soc_pct" in e["can"]) == (pt == "EV")


def test_vehicles_move():
    sim = make()
    a = {e["vehicle_id"]: (e["gps"]["lat"], e["gps"]["lon"]) for e in sim.tick(1.0)}
    for _ in range(5):
        b = {e["vehicle_id"]: (e["gps"]["lat"], e["gps"]["lon"]) for e in sim.tick(1.0)}
    assert sum(1 for k in a if a[k] != b[k]) >= 10


def test_demo_timeline_targets_exist_and_fits_three_minutes():
    sim = make()
    ids = {v.vehicle_id for v in sim.vehicles}
    assert all(vid in ids for _, vid, _ in DEMO_TIMELINE)
    assert max(t for t, _, _ in DEMO_TIMELINE) < 180


def test_overheat_fault_raises_coolant():
    sim = make()
    v = sim.by_id["KA01-FH-1007"]
    sim._trigger(v, "overheat")
    for _ in range(25):
        sim.step(v, 1.0)
    assert v.coolant > 110


def test_go_dark_suppresses_events():
    sim = make()
    v = sim.by_id["KA01-FH-1009"]
    sim._trigger(v, "go_dark")
    assert sim.step(v, 1.0) is None


def test_divert_enters_restricted_zone():
    sim = make()
    v = sim.by_id["KA01-FH-1003"]
    sim._trigger(v, "divert_restricted")
    eng = FleetHealthTransform(eng_gf := __import__("fleethealth.geo", fromlist=["x"]).load_geofences(config.GEOFENCES_FILE))
    breach = False
    for _ in range(200):
        e = sim.step(v, 1.0)
        if e and any(r.get("type") == "GEOFENCE_BREACH" for _, _, r in eng.process(e)):
            breach = True
            break
    assert breach
