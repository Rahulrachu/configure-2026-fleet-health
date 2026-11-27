"""Single source of truth for topic names and Kafka connection settings.

Every service (simulator, transform, alerts API) imports topic names from here,
so a topic-name mismatch between services is impossible by construction.
`tests/test_contract.py` additionally checks README, .env.example and
docker-compose.yml against these defaults.
"""
from __future__ import annotations

import os
from pathlib import Path

try:  # optional: load .env when running locally
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except Exception:  # pragma: no cover - dotenv is optional
    pass

ROOT = Path(__file__).resolve().parent.parent

# --------------------------------------------------------------------------
# Kafka topics (the three topics of the Fleet Health pipeline)
# --------------------------------------------------------------------------
DEFAULT_TOPIC_TRACKING = "fleet-tracking"   # raw GPS + CAN telemetry (input)
DEFAULT_TOPIC_HEALTH = "vehicle-health"     # health scores + health alerts (output)
DEFAULT_TOPIC_GEOFENCE = "geofence-alerts"  # geofence events (output)


def _env(*names: str, default: str = "") -> str:
    """Return the first non-empty env var among `names` (Condense aliases supported)."""
    for n in names:
        v = os.getenv(n)
        if v not in (None, ""):
            return v
    return default


TOPIC_TRACKING = _env("TOPIC_FLEET_TRACKING", "KAFKA_INPUT_TOPIC", default=DEFAULT_TOPIC_TRACKING)
TOPIC_HEALTH = _env("TOPIC_VEHICLE_HEALTH", default=DEFAULT_TOPIC_HEALTH)
TOPIC_GEOFENCE = _env("TOPIC_GEOFENCE", default=DEFAULT_TOPIC_GEOFENCE)
ALL_TOPICS = (TOPIC_TRACKING, TOPIC_HEALTH, TOPIC_GEOFENCE)


def kafka_config(**extra) -> dict:
    """librdkafka config built from env. Works for local PLAINTEXT and Condense SASL_SSL."""
    conf = {
        "bootstrap.servers": _env(
            "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER", "KAFKA_BROKERS", default="localhost:9092"
        ),
        "client.id": _env("KAFKA_CLIENT_ID", default="fleet-health"),
    }
    if "localhost" in conf["bootstrap.servers"]:
        conf["broker.address.family"] = "v4"  # avoid noisy ::1 connection attempts on local Kafka
    protocol = _env("KAFKA_SECURITY_PROTOCOL", default="PLAINTEXT").upper()
    conf["security.protocol"] = protocol
    if protocol.startswith("SASL"):
        conf["sasl.mechanism"] = _env("KAFKA_SASL_MECHANISM", default="PLAIN")
        conf["sasl.username"] = _env("KAFKA_SASL_USERNAME", "KAFKA_USERNAME")
        conf["sasl.password"] = _env("KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD")
    ca = _env("KAFKA_SSL_CA_LOCATION")
    if ca:
        conf["ssl.ca.location"] = ca
    conf.update(extra)
    return conf


GEOFENCES_FILE = Path(_env("GEOFENCES_FILE", default=str(ROOT / "config" / "geofences.json")))
FLEET_FILE = Path(_env("FLEET_FILE", default=str(ROOT / "config" / "fleet.json")))
