# Governance evidence

This note records how the Masar project's data is described, traced, controlled and kept. It covers the synthetic course dataset only. It is not legal advice or a compliance certificate.

## Dataset and ownership

- **Dataset:** `MASAR_SMALL_V1` — synthetic transport data supplied by the course (trips, drivers, GPS events). Manifest hash `20a7e45bed2980b9394c10e8532da3b9f40f614366bb2df26a88610253e768e3`, checked at every setup.
- **Source path:** `data/masar-small-v1/` in the course repository (`trips.csv`, `drivers.csv`, `late_trips.csv`, `gps.ndjson`, `gps_replay.ndjson`, `gps_late.ndjson`, `correction.csv`, `schema_change.csv`, `quality_cases.csv`, `manifest.json`).
- **Contains no real people:** ids such as `SYN_T0001`, `SYN_D001` and every row marked `synthetic` are invented. No real trips, phone numbers, identity numbers or GPS traces were added. A `synthetic=true` label would not make real data synthetic.
- **Permitted use:** learning ingestion, quality, traceability and controlled downstream use, including training features on Day 5 — for this course only.
- **Roles** (one learner holds all four in this exercise):

| Role | Responsibility in this project |
|---|---|
| Data owner | approves the purpose and who may use each layer |
| Operator | runs the pipeline, investigates failed runs (e.g. a failed candidate or a broken checkpoint) |
| Data steward | explains the quality rules (`MASAR_QUALITY_V1`) and the reasons in quarantine |
| Consumer | uses only the approved 75-trip snapshot and the unique-event table downstream |

In a real implementation, a change to a quality rule would be proposed by the steward and approved by the data owner before the rule version changes.

## Lineage and access

**Trips:**
`trips.csv` → Bronze `mini_lakehouse/bronze/trips` (Day 1, 144 receipts, batch ids `base_001` / `replay_002`) → staging + Silver (Day 2, 75 trips, dbt models in `day02/dbt`) → corrected Silver (Day 3, `SYN_T0001` SAR 23.00, revision 2, total SAR 1,880.60) → Day 4 candidates under `mini_lakehouse/staging/day04_quality/…` → **quarantine** (7 rows) or **revalidated approved snapshot** (75 trips) → Day 5 input.

**Events:**
`gps.ndjson`, `gps_replay.ndjson`, `gps_late.ndjson` (file SHA-256 in the producer receipts) → Kafka topic `masar-day04-<run_id>` (producer acknowledgments: topic, partition, offset) → raw Delta table (one row per message, 219 rows) with a Spark checkpoint `checkpoints/day04/gps_<run_id>` → unique-event snapshot (217 events by `event_id`).

Evidence: `reports/day04_stream_latest.json` and `reports/day04_quality_latest.json` under my `WORK` folder (`outputs/day01_bronze_8dcxs9dm`), included in `student/results/day04/`. The run id and topic of my run are recorded there.

**Intended access per layer (design):**

| Layer | Who may read it | Why |
|---|---|---|
| Bronze / raw Kafka table | operator, steward | contains raw identifiers and every redelivery; for audit and replay only |
| Quarantine | operator, steward | holds invalid rows and their raw JSON for diagnosis |
| Silver / approved snapshot | steward, consumer | trusted, validated business data |
| Gold / BI outputs (Day 5) | consumers | aggregated; no need for raw identifiers or raw GPS |

**Implemented in this lab:** the broker listens only on `127.0.0.1` inside the runtime; fixed synthetic inputs; a separate path per run; validation checks; quarantine; preserved reports; credentials never stored in the repository (GitHub tokens are typed into a hidden prompt and not saved).
**Design proposals, not implemented here:** user authentication, TLS, multi-user permissions and row-level access policies. A folder name or a green GX report does not enforce access.

## Quality and retention

- **Quality evidence:** `student/day04/LAB06_NOTES.md` — trusted 75 pass, mixed 82 fail, 7 quarantined with reasons (`MISSING_TRIP_ID`, `INVALID_FARE`, `UNKNOWN_DRIVER`, `INVALID_TIMESTAMP`, `INVALID_DURATION`, `INVALID_DISTANCE`, `INVALID_CITY`), rechecked 75 pass. Rejected-row rate 8.54 %. Delta-level checks from Day 3 (constraints, conflicts) in `student/day03/LAB04_NOTES.md`.
- **Monitoring signals:** volume per population (219 messages / 217 events / 82 candidates / 7 quarantined / 75 approved), rejected-row rate and reasons, scenario freshness (as defined in the course observability guide), and schema checks against the Silver contract.
- **Retention:** learning evidence (notebooks, notes, reports, daily handoff ZIPs on Drive) is kept until submission and the organizer's review. The broker's 168-hour setting and Delta's 7-day VACUUM retention are exercise configurations, not an organizational or legal retention period — and they are two different mechanisms (Kafka log vs Delta table versions).
- **Erasure procedure (training data):** to remove a record, delete it from the source and Silver with a Delta `DELETE`, rebuild downstream outputs, then let older Delta versions expire through `VACUUM` after the retention period. **Limit:** until VACUUM runs, the old version can still be read with time travel, and copies in older handoff ZIPs remain until those archives are deleted.
- **Never hide failures:** volumes, checkpoints and quarantine are not deleted to make a run look clean.
- Before using this design with real data, the organization's own privacy, access and retention rules and the official SDAIA references would apply.
