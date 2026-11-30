# Day 2 — Lab 03 evidence notes

## Identity

- Lab: Lab 03 — ELT and trusted Silver (03a staging, 03b incremental Silver, dbt)
- Run date: 2026-11-30
- Code version: course repository `almiyead-rgb/masar-ai-data-engineering-ksu` (main branch at time of run)
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), PySpark 3.5.8 local mode, delta-spark 3.3.3, dbt-core 1.9.8, dbt-spark 1.9.1
- Dataset: `MASAR_SMALL_V1`, manifest hash `20a7e45bed2980b9394c10e8532da3b9f40f614366bb2df26a88610253e768e3`
- Restored from: my own `day01_handoff.zip` on Drive → status `RESTORED_IN_SEPARATE_WORKSPACE` (48 files), active root `/content/masar-resume-day02-wnal8upz`
- Workspace: `outputs/day01_bronze_8dcxs9dm` (the same Day 1 Bronze project, continued)
- dbt workspace: `outputs/dbt_validation_5i8ukp4l` (isolated copy; report `reports/dbt_attempt.json`)

## What ran

- Setup + restore of my Day 1 handoff (Delta data and `_delta_log`, not only a pointer file).
- Lab 03a: `run_staging_lab` — typed staging snapshots `stg_trips`, `stg_drivers`, `stg_gps`.
- Lab 03b: `run_incremental_lab` — five Silver scenarios, then my PySpark check of unique trips and total fare.
- Lab 03 dbt: `run_dbt_lab` — real dbt Spark-session models, tests, source freshness and docs, four phases.
- No section skipped and no errors.

## Evidence and interpretation

### 03a — staging (types, timestamps, cities, drivers)

- All five staging checks returned `true`: `counts_verified`, `typed_values_match_source_oracle`, `drivers_unique_and_join_safe`, `gps_valid`, `delta_readback`.
- Observed staging counts: `stg_trips` **144**, `stg_drivers` **6**, `stg_gps` **216**.
- Staging reads Bronze trips version 1 (both deliveries) and drivers/GPS version 0.
- The sample shows `SYN_T0001` **twice** with city `Riyadh` and fare `18.00`. This is correct: typing is not deduplication, so staging still has 144 receipts.
- City labels are standardized: the 10 raw labels with spaces/lower case (e.g. `" riyadh "`) now read `Riyadh`, `Jeddah`, `Dammam`.
- Fares and distances are converted to `decimal(12,2)`; timestamps with `+03:00` are parsed once to UTC; `trip_date_local` is derived in Asia/Riyadh; `duration_seconds` = end − start.
- `drivers_unique_and_join_safe = true`: no duplicate driver key and no trip without a driver, so the trip→driver join keeps the receipt grain (it cannot multiply or drop trips).

### 03b — Silver and the five scenarios

All five checks returned `true`: `all_scenarios_match_independent_oracle`, `business_keys_unique`, `replay_preserves_business_content`, `late_rows_retained`, `actual_delta_files`.

| Scenario | Bronze receipts | Silver trips | Total fare (SAR) |
|---|---|---|---|
| Base | 144 | 72 | 1,794.60 |
| Transform rerun | 144 | 72 | 1,794.60 |
| Late batch `late_003` (3 trips) | 147 | 75 | 1,875.60 |
| Same-batch retry `late_003` | 147 | 75 | 1,875.60 |
| New delivery `late_replay_004` | 150 | 75 | 1,875.60 |

(Each scenario was checked by the lab against an independent reference; `all_scenarios_match_independent_oracle = true`.)

- Silver sample: `SYN_LATE001` Riyadh 25.00, `SYN_LATE002` Jeddah 27.00, `SYN_LATE003` Dammam 29.00 now appear **once**; `SYN_T0001` 18.00 appears **once**.
- The late trips add 25.00 + 27.00 + 29.00 = **81.00 SAR** → 1,794.60 + 81.00 = 1,875.60.
- **My check (Your turn):** I used `trip_key = "trip_id"` and ran `countDistinct("trip_id")` and `sum("fare_sar")` on the final Silver table → `{'trips': 75, 'total_fare': Decimal('1875.60')}`. This is after the replay `late_replay_004`, which proves the replay did not increase the unique trip count.
- **Rule used:** one row per `trip_id`. Candidates are chosen with a fixed order (`source_revision` desc, then `_source_file`, `_source_sha256`, `_batch_id`) and `row_number() = 1`, so the same input always picks the same row. Silver is updated with a Delta `MERGE ... ON t.trip_id = s.trip_id ... WHEN NOT MATCHED INSERT`, so an existing trip is never inserted twice.
- **Retry vs redelivery:** the same batch id `late_003` was a checked no-op (Bronze stayed 147); the new id `late_replay_004` was recorded in Bronze (150) but added no business trips.

### dbt

- Status: **`PASSED_DBT_NATIVE`**, 4 phases completed, `error: null`.

| Phase | Rows | Fare (SAR) |
|---|---|---|
| base | 72 | 1794.60 |
| rerun | 72 | 1794.60 |
| late | 75 | 1875.60 |
| late_replay | 75 | 1875.60 |

- Documentation: `dbt docs generate` documented **6 models** and **3 sources** (catalog sha256 `38047d8e…fe8b03`, metadata via `DESCRIBE TABLE EXTENDED`).
- Model chain: `source('bronze', …)` → `stg_trips` / `stg_drivers` / `stg_gps` → `int_trip_candidates` → `silver_trips` → `mart_city_daily`. `source()` points to a declared Bronze input; `ref()` links models so dbt knows the build order.
- `silver_trips` uses a 3-day lookback on `_ingested_at` (arrival time), not on the trip date, so late June 1 trips delivered later are still read.
- dbt ran on isolated copies of the Bronze snapshots; it did not replace the PySpark Silver table that continues to Day 3.

**Grain:** Bronze/staging = one receipt per row; Silver = one business trip per `trip_id`; `mart_city_daily` = one row per city per day.

**What this proves:** the pipeline types and validates the data, keeps relationships safe, and turns 150 receipts into 75 unique trips. Retries and redeliveries change Bronze receipts but not Silver business content.
**What this does not prove:** that every fare is the *approved* value. Day 2 only inserts missing keys; it does not apply corrections (that is the Day 3 revision policy). Passing tests prove their stated conditions, not every possible business rule.

## Quality risks

1. **Observed — counting the wrong layer.** Bronze has 150 trip receipts but only 75 business trips. Any report reading Bronze directly would double-count trips and revenue.
2. **Observed — city labels.** 10 raw labels had spaces/lower case. Without staging, "trips per city" would split each city into two groups. Staging normalizes them; an unknown label would become null and fail the staging check instead of being silently dropped.
3. **Plausible risk (not observed today) — filtering late data by the wrong clock.** A filter like `trip_date_local = current_date()` would miss the three late June 1 trips. The incremental lookback must use arrival time (`_ingested_at`).
4. **Plausible risk (not observed today) — GPS fan-out.** Joining trips to the 216 GPS events (3 per trip) before summing would triple-count fares.
5. **Plausible risk (handled by a guard) — same-revision conflict.** If two receipts for one `trip_id` had the same revision but different values, choosing one at random would hide a real problem. The pipeline stops instead.

## Rerun and recovery

- Re-running 03b on a completed Day 2 does not re-ingest; it re-checks the existing Silver read-only (`READBACK_RECHECKED_EXISTING_RESULTS`).
- The same late batch id cannot be appended twice; a new delivery needs a new batch id.
- Restoring a new session uses my own handoff in a separate workspace, so earlier work and notes are not overwritten.
- dbt runs in its own workspace, so a dbt failure would not damage the continuing Silver table.

## Decision and next step

Keep `trip_id` as the Silver business key and use a key-based MERGE, so retries and redeliveries stay idempotent. Next (Day 3): apply approved corrections with a revision rule — e.g. one fare from SAR 18 to SAR 23, exactly once.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
