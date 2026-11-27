<div align="center">

# Fleet Health

**Real-time fleet health and geofence intelligence, streaming end to end through Condense.**

Synthetic GPS + CAN telemetry → `fleet-tracking` → Condense Custom Transform → `vehicle-health` + `geofence-alerts` → live dashboard, at **~15 ms p50 end to end** (measured on a local broker).

![Fleet Health dashboard](assets/dashboard.png)

</div>

> **Configure 2026 hackathon entry.** Built from scratch as a real-time Kafka pipeline on Condense. Nothing in the
> pipeline is batch or offline: every alert is computed per event, in stream, the moment it arrives.
> All data is synthetic. Nothing here connects to, reads from, or controls a real vehicle.

---

## Why this wins attention in 3 minutes

| | What judges see |
|---|---|
| **Truly real-time** | Every event is scored the moment it lands. The header shows live msg/s per topic and measured end-to-end latency (p50 / p95). |
| **Explainable health score** | Each vehicle gets a 0–100 score built from 6 systems (thermal, electrical, tyres, brakes, diagnostics, driving), each shown as its own bar. |
| **Alerts that behave like production** | Debounce (no flapping), cooldown (no spam), escalation (warning → critical) and an **open → resolved lifecycle**. |
| **Predictive, not just reactive** | Linear trend on tyre pressure and temperature gives "critical in ~5 min" *before* the threshold is crossed. |
| **Geofencing in the stream** | Restricted-zone breach, depot and customer-site arrival/departure with dwell time, and school-zone speeding. |
| **Silence is a signal** | A watchdog flags `TELEMETRY_LOST` when a vehicle goes dark, and resolves it when it comes back. |
| **Reproducible demo** | A scripted incident timeline fires the same story every run, inside 3 minutes. |
| **Proven** | 34 automated tests, plus a live end-to-end probe (`scripts/e2e_check.py`) you can run against Condense itself. |

---

## Architecture

![Architecture](assets/architecture.svg)

```mermaid
flowchart LR
  SIM[fleet_simulator.py<br/>12 synthetic vehicles<br/>GPS + CAN @ 1 Hz] -->|Kafka produce or HTTP POST| IN[Condense input connector]
  IN --> T1[(fleet-tracking)]
  T1 --> TR[Custom Transform<br/>transform.py]
  TR --> T2[(vehicle-health)]
  TR --> T3[(geofence-alerts)]
  T2 --> API[alerts_api.py<br/>REST + SSE]
  T3 --> API
  T1 -. ingest rate .-> API
  T3 -. optional .-> OUT[Condense output connector<br/>webhook / sink]
  API --> UI[Live dashboard<br/>map · scores · alerts]
```

### Kafka topics (single source of truth: `fleethealth/config.py`)

| Topic | Producer | Consumers | Records |
|---|---|---|---|
| `fleet-tracking` | `fleet_simulator.py` (directly, or via the Condense input connector) | `transform.py`, `alerts_api.py` (ingest rate) | `fleet.telemetry.v1` raw GPS + CAN, key = `vehicle_id` |
| `vehicle-health` | `transform.py` | `alerts_api.py` | `fleet.health.v1` snapshots (`kind: snapshot`) and health/predictive/connectivity alerts (`kind: alert`) |
| `geofence-alerts` | `transform.py` | `alerts_api.py`, optional output connector | `fleet.alert.v1` geofence alerts (`kind: alert`) |

Every service imports topic names from one module and every name can be overridden with the same env vars
(`TOPIC_FLEET_TRACKING`, `TOPIC_VEHICLE_HEALTH`, `TOPIC_GEOFENCE`). `tests/test_contract.py` fails the build if
the README, `.env.example`, `docker-compose.yml` or the code ever disagree.

### Repository

```
fleet-health/
├── fleet_simulator.py        synthetic GPS + CAN fleet, demo/calm/chaos scenarios, kafka|http|stdout sinks
├── transform.py              Condense Custom Transform: scoring, alerts, prediction, geofencing, watchdog
├── alerts_api.py             FastAPI: consumes all 3 topics, REST + Server-Sent Events, serves the dashboard
├── fleethealth/              shared: config (topics + Kafka auth), kafka_io, geo
├── dashboard/                index.html · styles.css · app.js · vendored Leaflet (no build step, no CDN for JS)
├── config/                   fleet.json (vehicles + routes) · geofences.json (polygons)
├── tests/                    transform · simulator · API · contract tests
├── scripts/                  e2e_check.py · capture_samples.py · run_local.sh
├── samples/                  real records captured from a live run + alert timeline + e2e output
├── docs/                     DEMO_SCRIPT.md · SUBMISSION_CHECKLIST.md
├── assets/                   architecture.svg · dashboard screenshots
├── Dockerfile                Condense Custom Transform image (FROM/WORKDIR/COPY/RUN/EXPOSE/CMD)
├── docker/                   Dockerfile.api · Dockerfile.simulator
├── docker-compose.yml        Kafka (KRaft) + topic init + transform + API + simulator
├── requirements.txt · requirements-dev.txt · .env.example · Makefile
```

---

## Quick start (local)

**Option A, Docker (one command):**

```bash
cp .env.example .env
docker compose up --build
# open http://localhost:8000
```

Compose starts Kafka, creates the three topics, then runs the transform, the API/dashboard and the simulator
(`demo` scenario). The transform's health endpoint is on http://localhost:8081.

**Option B, Python against any Kafka (Python 3.11+):**

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env                    # KAFKA_BOOTSTRAP_SERVERS=localhost:9092 by default
docker compose up -d kafka kafka-init   # or point .env at your own broker
./scripts/run_local.sh                  # transform + API + simulator; Ctrl-C stops all
# open http://localhost:8000
```

Or run each piece in its own terminal: `python transform.py`, `python alerts_api.py`, `python fleet_simulator.py`.

**Verify:**

```bash
make test                       # 34 tests, no Kafka needed
python scripts/e2e_check.py     # live probe through the running transform
# PASS  fleet-tracking -> transform -> vehicle-health + geofence-alerts  (event -> transform output 2 ms)
```

---

## Deploy on Condense

These steps follow the Condense *Getting Started* flow: **input connector → custom transform → output connector**,
all inside one workspace pipeline. Use the synthetic data only, in your sandbox workspace.

### 1. Topics

Workspace → **Kafka Management → Kafka Topics → Create Topic**, three times:
`fleet-tracking`, `vehicle-health`, `geofence-alerts` (3 partitions is plenty). Use these exact names, or set the
`TOPIC_*` env vars everywhere to whatever you chose.

### 2. Input connector → `fleet-tracking`

Pipeline canvas → **Add Connector → Input**. Pick the ingestion connector your sandbox offers and set its
**Output Topic = `fleet-tracking`**. Then point the simulator at it:

- **HTTP/HTTPS input connector:** `SIM_SINK=http`, `INGEST_HTTP_URL=<connector endpoint>` (and `INGEST_HTTP_TOKEN` if it needs one).
- **Kafka access with workspace credentials:** `SIM_SINK=kafka` with `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL=SASL_SSL`,
  `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` from the workspace's Kafka connection details.

The transform unwraps common connector envelopes (`{"data": …}`, `{"payload": "<json>"}`, `{"value": …}`,
`{"body": …}`), so either path works without code changes.

Check it: **Kafka Topics → `fleet-tracking` → Messages** shows events arriving every second.

### 3. Custom Transform (`transform.py`)

1. Push this repo to GitHub.
2. **Applications → Create Application** → connect GitHub, pick the repo and branch.
   Application name `fleethealth` (lowercase), **Publish as a custom: Transform**, version `v1`.
3. **Develop Application** opens the IDE. In the **ENVs** panel set:
   `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`,
   `TOPIC_FLEET_TRACKING=fleet-tracking`, `TOPIC_VEHICLE_HEALTH=vehicle-health`, `TOPIC_GEOFENCE=geofence-alerts`, `PORT=8081`.
4. Test before building: **Publish** tester → topic `fleet-tracking`, paste one line from `samples/fleet-tracking.jsonl`
   (update its `ts` to now). **Subscribe** tester on `vehicle-health` shows the snapshot.
5. **Build Application** → image name + tag (e.g. `v1.0.0`). The root `Dockerfile` has the FROM / WORKDIR / COPY / RUN /
   EXPOSE / CMD instructions Condense requires. Watch the Build Logs.
6. **Publish Application** as **Transform**.
7. Pipeline canvas → **Add Transform → Custom** → `fleethealth` / `v1` → confirm ENVs → **Deploy**.
   Input `fleet-tracking`, outputs `vehicle-health` and `geofence-alerts`.

### 4. Output connector (optional, shows the full Getting Started shape)

**Add Connector → Output**, e.g. an HTTP/HTTPS output connector with **Input Topic = `geofence-alerts`** to forward
breaches to any webhook (webhook.site works for a demo).

### 5. Dashboard

Run `alerts_api.py` anywhere that can reach the workspace Kafka (your laptop is fine) with the same Kafka env vars:

```bash
python alerts_api.py     # http://localhost:8000
```

It can also be built as a second Condense Application with **Expose HTTP(s) Server** on port `8000`
(`docker/Dockerfile.api`).

### 6. Prove it's live on Condense

```bash
python scripts/e2e_check.py   # with your Condense Kafka env vars set
```

---

## What the transform computes

**Health score.** Six component scores (0–100), weighted thermal 25%, tyres 20%, electrical 15%, brakes 15%,
diagnostics 15%, driving 10%. A single failing system caps the total at *(worst component + 35)*, so one cooked
engine can never hide behind five healthy systems. The score is EWMA-smoothed (α = 0.35) for a calm UI, but never
smoothed more than 10 points above the raw score, so critical conditions always show.
Status: `healthy` ≥ 80 · `watch` 60–79 · `critical` < 60.

**Alert types**

| Type | Topic | Severity | Fires when |
|---|---|---|---|
| `ENGINE_OVERHEAT` | `vehicle-health` | critical | ICE coolant ≥ 110 °C |
| `LOW_OIL_PRESSURE` | `vehicle-health` | critical | oil < 100 kPa while rpm > 700 |
| `PACK_OVERTEMP` | `vehicle-health` | critical | EV pack ≥ 52 °C |
| `LOW_SOC` | `vehicle-health` | warning | EV state of charge < 15 % |
| `LOW_AUX_BATTERY` | `vehicle-health` | warning | 12 V battery < 11.8 V |
| `TIRE_PRESSURE_LOW` | `vehicle-health` | warning → critical | any tyre < 80 % of nominal (critical < 70 %) |
| `BRAKE_WEAR` | `vehicle-health` | warning | pads < 3 mm |
| `DTC_ACTIVE` | `vehicle-health` | warning / critical | any fault code (critical for misfire, over-temp, oil, HV pack, ECM comms) |
| `HARSH_BRAKING` | `vehicle-health` | warning | longitudinal accel ≤ −3.5 m/s² (instant event) |
| `HEALTH_DEGRADED` | `vehicle-health` | critical | score drops below 60, names the weakest system |
| `PREDICT_TIRE_FAILURE` | `vehicle-health` | warning | pressure trend reaches critical within 15 min |
| `PREDICT_OVERHEAT` | `vehicle-health` | warning | temperature trend reaches its limit within 5 min |
| `TELEMETRY_LOST` | `vehicle-health` | critical | no event for 20 s (watchdog); resolved on the next event |
| `GEOFENCE_BREACH` | `geofence-alerts` | critical | enters a `restricted` zone |
| `GEOFENCE_EXIT` | `geofence-alerts` | info | leaves a restricted zone, with dwell time |
| `ZONE_SPEEDING` | `geofence-alerts` | warning | > limit + 5 km/h inside a `speed_zone` |
| `DEPOT_ARRIVAL` / `DEPOT_DEPARTURE` | `geofence-alerts` | info | enters / leaves a `depot`, with dwell time |
| `SITE_ARRIVAL` / `SITE_DEPARTURE` | `geofence-alerts` | info | enters / leaves a `customer` site, with dwell time |

Threshold alerts need 2 consecutive samples to open and 2 clear samples to resolve, then respect a 90 s cooldown.
Predictions only run inside the upper operating band, so noise and warm-up never trigger them (tested).
Invalid, out-of-range and out-of-order events are dropped and counted.

---

## Message schemas (real records in `samples/`)

**`fleet-tracking`** (`fleet.telemetry.v1`)

```json
{"schema":"fleet.telemetry.v1","event_id":"775f8266-…","vehicle_id":"KA01-FH-1007","ts":1795817227504,"seq":3,
 "gps":{"lat":12.970729,"lon":77.663295,"speed_kph":40.7,"heading_deg":109.3,"hdop":0.64,"sats":12},
 "can":{"rpm":2281,"aux_battery_v":13.9,"tire_pressure_kpa":{"fl":611.3,"fr":619.7,"rl":607.6,"rr":625.2},
        "brake_pad_mm":9.7,"odometer_km":58434.76,"accel_long_mps2":0.85,"dtc":[],
        "engine_coolant_temp_c":89.3,"oil_pressure_kpa":305.0,"fuel_level_pct":83.1},
 "meta":{"powertrain":"ICE","model":"Tata Ultra T.16","driver":"Priya Menon","route":"R-ECITY-LOOP","source":"fleet-simulator","synthetic":true}}
```

EV vehicles send `battery_pack_temp_c` and `battery_soc_pct` instead of coolant, oil and fuel.

**`vehicle-health`** snapshot (`fleet.health.v1`), captured mid-overheat:

```json
{"schema":"fleet.health.v1","kind":"snapshot","vehicle_id":"KA01-FH-1007","ts":1795817265515,"event_ts":1795817265507,
 "score":57.4,"raw_score":47.4,"status":"critical",
 "components":{"thermal":12.4,"electrical":100.0,"tyres":100.0,"brakes":100.0,"diagnostics":100.0,"driving":100.0},
 "position":{"lat":12.962278,"lon":77.688079,"speed_kph":47.4,"heading_deg":109.3},
 "signals":{"engine_coolant_temp_c":116.6,"oil_pressure_kpa":338.5,"…":"…"},
 "active_alerts":["ENGINE_OVERHEAT","HEALTH_DEGRADED","PREDICT_OVERHEAT"],"zones":[],"predictions":{},
 "meta":{"…":"…"},"pipeline":{"event_to_transform_ms":8,"seq":41}}
```

**Alerts** (`fleet.alert.v1`, on `vehicle-health` or `geofence-alerts`), abbreviated:

```json
{"schema":"fleet.alert.v1","kind":"alert","alert_id":"…","vehicle_id":"KA01-FH-1003","ts":…,"event_ts":…,
 "type":"GEOFENCE_BREACH","category":"geofence","severity":"critical","state":"open",
 "title":"Restricted zone breach","message":"Entered Vidhana Soudha Secure Zone at 57 km/h","value":57.0,"threshold":null,
 "lat":12.98,"lon":77.59,"driver":"Kiran Shetty","model":"Tata Ace EV","source_event_id":"…",
 "geofence":{"id":"gf-restricted-cbd","name":"Vidhana Soudha Secure Zone","kind":"restricted"},"transition":"enter"}
```

`state` is `open` or `resolved`; a resolved alert carries `resolves: <alert_id>` of the alert it closes.
Categories: `health`, `predictive`, `geofence`, `connectivity`.

Full captured output: `samples/fleet-tracking.jsonl`, `samples/vehicle-health.jsonl`, `samples/geofence-alerts.jsonl`,
the human-readable `samples/ALERT_TIMELINE.md`, and `samples/e2e_check_output.txt`.

---

## Alerts API

| Method | Path | Returns |
|---|---|---|
| GET | `/` | live dashboard |
| GET | `/api/stream` | Server-Sent Events: `init`, then `vehicles`, `alerts`, `stats` pushed every 500 ms |
| GET | `/api/fleet` | latest state of every vehicle (score, components, position, trail) |
| GET | `/api/vehicles/{id}` | one vehicle with score history and its alerts |
| GET | `/api/alerts` | feed; filters `severity`, `category`, `vehicle_id`, `state`, `limit` |
| POST | `/api/alerts/{id}/ack` | acknowledge an alert |
| GET | `/api/geofences` | geofence polygons |
| GET | `/api/stats` | msg/s per topic, totals, latency p50/p95, fleet KPIs, Kafka liveness |
| GET | `/healthz` | liveness + Kafka freshness |

---

## Configuration

All settings are env vars, documented in `.env.example` (copy it to `.env`). The ones that matter most:

| Variable | Default | Used by |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | all |
| `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_*` | `PLAINTEXT` | all (set `SASL_SSL` + credentials for Condense) |
| `TOPIC_FLEET_TRACKING` / `TOPIC_VEHICLE_HEALTH` / `TOPIC_GEOFENCE` | `fleet-tracking` / `vehicle-health` / `geofence-alerts` | all |
| `SIM_SINK` · `SIM_SCENARIO` · `SIM_RATE_HZ` · `SIM_SPEEDUP` | `kafka` · `demo` · `1` · `6` | simulator |
| `INGEST_HTTP_URL` · `INGEST_HTTP_TOKEN` | — | simulator, `SIM_SINK=http` |
| `ALERT_DEBOUNCE_SAMPLES` · `ALERT_COOLDOWN_S` · `STALE_AFTER_S` | `2` · `90` · `20` | transform |
| `TIRE_NOMINAL_KPA` · `PREDICT_HORIZON_MIN` | `620` · `15` | transform |
| `API_PORT` · `API_OFFSET_RESET` | `8000` · `latest` | API |

Aliases accepted for Condense-style naming: `KAFKA_BOOTSTRAP_SERVER`, `KAFKA_INPUT_TOPIC`, `KAFKA_USERNAME`,
`KAFKA_PASSWORD`. Advanced: `GEOFENCES_FILE`, `FLEET_FILE`, `SCORE_EWMA_ALPHA`, `SIM_SEED`, `API_GROUP_ID`,
`API_MAX_ALERTS`, `API_TRAIL_POINTS`.

Geofences live in `config/geofences.json` (`restricted`, `depot`, `speed_zone`, `customer`); vehicles and routes in
`config/fleet.json`. Edit either and restart; no code changes needed.

---

## Demo

The `demo` scenario fires a scripted story so the 3-minute video is identical every take. Full script with
timings and narration: [`docs/DEMO_SCRIPT.md`](docs/DEMO_SCRIPT.md). Submission checklist:
[`docs/SUBMISSION_CHECKLIST.md`](docs/SUBMISSION_CHECKLIST.md).

![Vehicle detail](assets/dashboard-vehicle.png)

## Safety

Synthetic data only, generated by `fleet_simulator.py` and flagged `"synthetic": true` on every record. The system
is read-only monitoring: it has no actuation path and sends nothing to any vehicle. Probe traffic from
`scripts/e2e_check.py` uses `E2E-` vehicle ids, which the dashboard and the watchdog ignore.

## License

MIT
