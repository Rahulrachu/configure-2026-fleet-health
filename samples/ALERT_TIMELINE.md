# Alert timeline — captured from a live run of the demo scenario

Real records read off Kafka while `fleet_simulator.py --scenario demo`, `transform.py` and `alerts_api.py` were running.
`t` = seconds since the simulator's first event.

| t (s) | topic | severity | type | vehicle | message |
|---:|---|---|---|---|---|
| 13 | `geofence-alerts` | info | DEPOT_DEPARTURE | KA01-FH-1001 | Left Electronic City Depot after 15s |
| 21 | `vehicle-health` | warning | PREDICT_OVERHEAT | KA01-FH-1007 | Temperature rising 14.2°C/min — limit in ~1.0 min |
| 34 | `vehicle-health` | critical | ENGINE_OVERHEAT | KA01-FH-1007 | Coolant at 112°C (limit 110°C) |
| 36 | `geofence-alerts` | warning | ZONE_SPEEDING | KA01-FH-1011 | 50 km/h in Koramangala School Zone (limit 25) |
| 38 | `vehicle-health` | critical | HEALTH_DEGRADED | KA01-FH-1007 | Health score 57/100, weakest system: thermal |
| 46 | `geofence-alerts` | info | DEPOT_ARRIVAL | KA01-FH-1006 | Entered Electronic City Depot at 46 km/h |
| 65 | `geofence-alerts` | critical | GEOFENCE_BREACH | KA01-FH-1003 | Entered Vidhana Soudha Secure Zone at 57 km/h |
| 67 | `geofence-alerts` | info | DEPOT_DEPARTURE | KA01-FH-1006 | Left Electronic City Depot after 21s |
| 75 | `geofence-alerts` | info | GEOFENCE_EXIT | KA01-FH-1003 | Left Vidhana Soudha Secure Zone after 10s |
| 84 | `vehicle-health` | critical | DTC_ACTIVE | KA01-FH-1005 | Fault code: P0300 Random/multiple cylinder misfire |
| 90 | `vehicle-health` | warning | PREDICT_TIRE_FAILURE | KA01-FH-1011 | Pressure falling 26 kPa/min — critical in ~5 min |
| 127 | `vehicle-health` | critical | TELEMETRY_LOST | KA01-FH-1009 | No data for 20s — last seen here |
| 128 | `geofence-alerts` | info | SITE_ARRIVAL | KA01-FH-1004 | Entered KIA Air Cargo Terminal at 41 km/h |
| 132 | `vehicle-health` | warning | TIRE_PRESSURE_LOW | KA01-FH-1011 | RL tyre at 494 kPa (80% of nominal) |
| 147 | `geofence-alerts` | info | DEPOT_ARRIVAL | KA01-FH-1008 | Entered Whitefield Hub at 60 km/h |
| 153 | `geofence-alerts` | info | DEPOT_ARRIVAL | KA01-FH-1011 | Entered Electronic City Depot at 56 km/h |
| 154 | `vehicle-health` | resolved | HEALTH_DEGRADED | KA01-FH-1007 | Health recovered to 69/100 |
| 155 | `vehicle-health` | resolved | ENGINE_OVERHEAT | KA01-FH-1007 | Recovered · Coolant at 108°C (limit 110°C) |
| 161 | `geofence-alerts` | info | DEPOT_DEPARTURE | KA01-FH-1008 | Left Whitefield Hub after 14s |
| 163 | `vehicle-health` | resolved | TELEMETRY_LOST | KA01-FH-1009 | Telemetry restored |
| 164 | `vehicle-health` | critical | TIRE_PRESSURE_LOW | KA01-FH-1011 | RL tyre at 432 kPa (70% of nominal) |
| 165 | `vehicle-health` | critical | HEALTH_DEGRADED | KA01-FH-1011 | Health score 59/100, weakest system: tyres |
| 168 | `geofence-alerts` | info | DEPOT_DEPARTURE | KA01-FH-1011 | Left Electronic City Depot after 15s |
| 171 | `geofence-alerts` | info | SITE_DEPARTURE | KA01-FH-1004 | Left KIA Air Cargo Terminal after 43s |
| 177 | `geofence-alerts` | warning | ZONE_SPEEDING | KA01-FH-1001 | 40 km/h in Koramangala School Zone (limit 25) |
