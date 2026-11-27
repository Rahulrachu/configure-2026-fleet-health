"""Contract tests: topic names, env vars, docs and dashboard wiring can never drift apart."""
import re

from dotenv import dotenv_values

from fleethealth import config

ROOT = config.ROOT
TOPICS = [config.DEFAULT_TOPIC_TRACKING, config.DEFAULT_TOPIC_HEALTH, config.DEFAULT_TOPIC_GEOFENCE]


def read(p):
    return (ROOT / p).read_text()


def test_topic_defaults():
    assert TOPICS == ["fleet-tracking", "vehicle-health", "geofence-alerts"]
    assert len(set(config.ALL_TOPICS)) == 3


def test_env_example_matches_code():
    env = dotenv_values(ROOT / ".env.example")
    assert env["TOPIC_FLEET_TRACKING"] == config.DEFAULT_TOPIC_TRACKING
    assert env["TOPIC_VEHICLE_HEALTH"] == config.DEFAULT_TOPIC_HEALTH
    assert env["TOPIC_GEOFENCE"] == config.DEFAULT_TOPIC_GEOFENCE
    assert env["SIM_SINK"] == "kafka" and env["SIM_SCENARIO"] == "demo"  # inline comments parsed away
    # every env var the code reads is documented in .env.example
    code = "".join(read(f) for f in ("fleethealth/config.py", "transform.py", "fleet_simulator.py", "alerts_api.py"))
    used = set(re.findall(r'os\.getenv\("([A-Z0-9_]+)"', code)) | set(re.findall(r'_env\("([A-Z0-9_]+)"', code))
    used -= {"KAFKA_INPUT_TOPIC", "KAFKA_BOOTSTRAP_SERVER", "KAFKA_BROKERS", "KAFKA_USERNAME", "KAFKA_PASSWORD",
             "KAFKA_CLIENT_ID", "GEOFENCES_FILE", "FLEET_FILE", "API_DISABLE_KAFKA", "API_GROUP_ID", "API_HOST",
             "API_MAX_ALERTS", "API_TRAIL_POINTS", "SCORE_EWMA_ALPHA", "SIM_SEED"}  # aliases / advanced, documented in README
    documented = read(".env.example")
    missing = [v for v in sorted(used) if v not in documented]
    assert not missing, f"undocumented env vars: {missing}"


def test_compose_uses_same_topics():
    compose = read("docker-compose.yml")
    for t in TOPICS:
        assert compose.count(t) >= 2, t  # created by kafka-init AND passed to services


def test_readme_matches_code():
    readme = read("README.md")
    for t in TOPICS:
        assert f"`{t}`" in readme, t
    for f in ("fleet_simulator.py", "transform.py", "alerts_api.py", "scripts/e2e_check.py", ".env.example", "docker compose up --build"):
        assert f in readme, f
    for ep in ("/api/stream", "/api/fleet", "/api/alerts", "/api/stats", "/healthz"):
        assert ep in readme and ep in read("alerts_api.py"), ep
    # every alert type the transform can emit is documented
    from transform import TITLES

    for rule in TITLES:
        assert rule in readme, f"alert type {rule} missing from README"


def test_demo_script_matches_simulator_timeline():
    from fleet_simulator import DEMO_TIMELINE

    demo = read("docs/DEMO_SCRIPT.md")
    for _, vid, _ in DEMO_TIMELINE:
        assert vid in demo, vid


def test_dashboard_ids_exist():
    html, js = read("dashboard/index.html"), read("dashboard/app.js")
    ids = set(re.findall(r'\$\("#([a-z0-9-]+)"\)', js))
    for i in ids:
        assert f'id="{i}"' in html, f"#{i} used in app.js but missing in index.html"
    for k in ("tracking", "health", "geofence"):
        assert f'id="rate-{k}"' in html and f'id="pn-{k}"' in html and f'data-topic="{k}"' in html


def test_dockerfile_has_condense_required_instructions():
    df = read("Dockerfile")
    for instr in ("FROM ", "WORKDIR ", "COPY ", "RUN ", "EXPOSE ", "CMD "):
        assert instr in df, instr
    assert "transform.py" in df
