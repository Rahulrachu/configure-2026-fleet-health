#!/usr/bin/env bash
# Run the full pipeline on your machine against a Kafka at $KAFKA_BOOTSTRAP_SERVERS (default localhost:9092).
# Start Kafka first, e.g.:  docker compose up -d kafka kafka-init
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || cp .env.example .env
mkdir -p .logs
python transform.py   > .logs/transform.log 2>&1 & T=$!
python alerts_api.py  > .logs/api.log 2>&1 & A=$!
trap 'kill $T $A $S 2>/dev/null || true' EXIT INT TERM
sleep 3
echo "Dashboard: http://localhost:8000   (transform health: http://localhost:8081)"
python fleet_simulator.py "$@" & S=$!
wait $S
