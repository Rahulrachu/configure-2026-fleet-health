# Demo script (2:50)

The `demo` scenario is deterministic: incidents fire at fixed seconds after `fleet_simulator.py` starts
(`DEMO_TIMELINE` in the code). Times below are **seconds after you start the simulator**, taken from a real run
(`samples/ALERT_TIMELINE.md`). Alerts can land a second or two either side.

## Before you hit record

1. Transform deployed and running on Condense (pipeline canvas shows input connector → `fleethealth` transform → output).
2. `python alerts_api.py` running, dashboard open at http://localhost:8000, browser full-screen at 1600 px wide or more.
3. A terminal ready with `python fleet_simulator.py --scenario demo` (Kafka or HTTP sink, Condense env vars set).
4. Close other tabs and notifications. Zoom the browser to 90 % if the drawer feels tight.

## Shot list

| Video time | Sim time | On screen | Say (roughly) |
|---|---|---|---|
| 0:00 | — | Condense pipeline canvas | "Fleet Health turns raw vehicle telemetry into live health and safety decisions, entirely in-stream on Condense. Synthetic GPS and CAN data enters `fleet-tracking`, our custom transform scores every event, and writes `vehicle-health` and `geofence-alerts`." |
| 0:15 | 0 s | Terminal: start the simulator, then switch to the dashboard | "Twelve synthetic trucks and EV vans around Bengaluru, one event per second each." |
| 0:20 | 5 s | Header: live msg/s on all three topics, latency | "This is live: twelve messages a second into the transform, and about fifteen milliseconds from the vehicle's timestamp to this screen." |
| 0:30 | 20 s | **KA01-FH-1007**: `PREDICT_OVERHEAT` appears | "Before anything breaks, the transform sees coolant climbing fourteen degrees a minute and predicts the limit about a minute out." |
| 0:45 | 34–38 s | `ENGINE_OVERHEAT` critical toast, then `HEALTH_DEGRADED`; click 1007 | "There it is: critical overheat. The score drops to the fifties and the drawer shows exactly why: the thermal bar collapses while the other five systems stay green." |
| 1:05 | 65 s | **KA01-FH-1003** `GEOFENCE_BREACH` on `geofence-alerts`, marker inside the red zone | "Geofencing runs in the same stream: 1003 just entered the Vidhana Soudha secure zone at 57 km/h. Ten seconds later we get the exit with dwell time." |
| 1:25 | 84 s | **KA01-FH-1005** `DTC_ACTIVE` P0300 | "A misfire code arrives over CAN. It's decoded, marked critical, and the vehicle moves out of healthy." |
| 1:35 | 90 s | **KA01-FH-1011** `PREDICT_TIRE_FAILURE`; click 1011 | "Here's the one fleet managers care about: a slow puncture. Pressure is falling 26 kPa a minute, so we warn about five minutes before it's critical, while the tyre still looks fine." |
| 2:00 | 127 s | **KA01-FH-1009** goes grey, `TELEMETRY_LOST` | "Silence is a signal too. 1009 drove into a dead zone and the watchdog flagged it after twenty seconds." |
| 2:10 | 132 s | 1011 `TIRE_PRESSURE_LOW` warning | "And the tyre we predicted now crosses the warning threshold." |
| 2:25 | 154–164 s | 1007 alerts turn green (resolved), 1009 `Telemetry restored`, 1011 escalates to critical | "Alerts have a full lifecycle: 1007 cooled down and resolved itself, 1009 is back online, and 1011 escalated to critical exactly as predicted." |
| 2:40 | — | Filter chips: Critical, then Predictive; hover the pipeline bar | "Debounced, de-duplicated, explainable and predictive, all computed per event on Condense. That's Fleet Health." |
| 2:50 | — | End | |

## Tips

- If you start recording late, restart the simulator: the story replays from zero.
- `SIM_SPEEDUP=6` keeps markers visibly moving on the map; timestamps stay real-time.
- Want a calmer background for B-roll? `--scenario calm`. Stress test? `--scenario chaos --vehicles 12 --rate 2`.
