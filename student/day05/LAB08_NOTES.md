# Day 5 — Lab 08 evidence notes

## Identity

- Lab: Lab 08 — Consume the release: BI reconciliation, time-aware AI features, NULL future labels, CSV exports
- Run date: 2026-12-03
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19, Spark 3.5.8, Delta Lake 3.3.3
- Dataset: `MASAR_SMALL_V1`; input = the release selected by `reports/day05_gold_latest.json` (from Lab 07)
- Workspace: `outputs/day01_bronze_8dcxs9dm` (active root `/content/masar-resume-day05-7cmzdy93`)
- Reports: `reports/day05_serving_latest.json`, the eight CSV exports under `reports/serving/<export_id>/`, and `day05_metrics.json`

## What ran

- `run_serving_lab` read the selected release, checking the manifest hash, the pinned table versions and the content hashes.
- It exported the eight products to CSV and read every file back to compare it.
- It ran the BI SQL query (`day05/sql/bi_zone_summary.sql`) on the pinned Delta fact table.
- It ran the product checks.
- No section was skipped and there were no errors.

## Evidence and interpretation

All 16 checks returned `true`:

- **Schema and keys:** one `*_schema_and_keys` check for each of the eight products.
- **Fact grain:** `fact_grain_75`, so the fact table has one row per trip.
- **Joins:** `foreign_keys_valid`.
- **Totals:** `gold_fact_totals_match` and `group_grains_reconcile`.
- **GPS join:** `events_aggregated_before_join`.
- **AI features:** `feature_availability_checked` and `feature_label_keys_aligned`.
- **Labels:** `labels_not_fabricated`.

### BI reconciliation (Spark SQL over `bi.fact_trips`)

| zone_key | trip_count | total_fare_sar |
|---|---:|---:|
| Z_DAMMAM | 25 | 670.40 |
| Z_JEDDAH | 25 | 625.20 |
| Z_RIYADH | 25 | 585.00 |
| **Total** | **75** | **1,880.60** |

- **Totals reconcile:** 670.40 + 625.20 + 585.00 = **SAR 1,880.60**, and 25 × 3 = **75 trips**. These are the same totals as the approved Day 4 snapshot.
- **Why check each group:** a trip assigned to the wrong city would leave the grand total unchanged. Checking each city's count and fare catches that.
- **GPS events:** they were **counted per `trip_id` first and then left-joined**, giving 217 recorded GPS events in the fact table. Joining raw events directly to trips would repeat each trip's fare once per event. The 3 late trips with no GPS keep an event count of 0.

### AI features and labels

**Feature example (Dammam):**

| Field | Value |
|---|---|
| `as_of_utc` (the decision cutoff) | `2026-06-04T03:05:00Z` (06:05 Riyadh) |
| `history_window_start_utc` | `2026-06-03T03:05:00Z`, so the window is the prior 24 hours |
| `prediction_hour_utc` | `2026-06-04T04:00:00Z` (07:00–08:00 Riyadh), the next complete hour |
| `completed_trips_24h` | `8` |
| `avg_duration_seconds_24h` | `1470.00` |
| `max_source_available_at_utc` | `2026-06-04T03:00:00Z`, which is before the cutoff |

**Future label example (Dammam):**

| Field | Value |
|---|---|
| `target_trip_count` | `None` |
| `label_status` | `UNOBSERVED` |
| `label_available_at_utc` | `None` |

- **Selected historical feature:** `completed_trips_24h = [8, 8, 8]`, which is 8 eligible historical trips for each city.

### Your turn: one row-count difference, and keeping labels apart from inputs

- **Row-count difference:**
  - `bi.fact_trips` has **75** rows, one per trip.
  - `ai.zone_hourly_features` has **3** rows, one per city for one decision cutoff and one prediction hour.
  - The feature table summarises the trips each city completed in the prior 24-hour window (8 per city here). Fewer rows means a different grain and time window; **no trips were lost**, and the fact table still reconciles to 75 trips and SAR 1,880.60.
- **Why `completed_trips_24h` is a valid input:**
  - It uses only completed trips whose source data was available by the cutoff (`max_source_available_at_utc` 03:00Z ≤ `as_of_utc` 03:05Z).
  - That data existed at the moment of the decision.
- **Why `target_trip_count` cannot be an input:**
  - It is the number of trips in the **next** hour (04:00Z), which is not known at 03:05Z.
  - Using it as an input would leak the future into the model, and the model would look perfect in testing but could not work in real use.
  - It stays a separate label.
- **Unknown is not zero:**
  - The label is `NULL` with status `UNOBSERVED`, because no outcome has been observed yet.
  - In the CSV export, NULL is written as an **empty field**. A consumer must not read it as 0, because 0 would claim that no trips happened.

**What this proves:**
- BI and AI consumers read the same pinned, validated release.
- The per-city and grand totals reconcile.
- Features respect the decision time, and future labels are not invented.

**What this does not prove:**
- Model training or accuracy, since there are no observed labels.
- A Power BI connector run, or a public deployment.
- The city is a proxy, not a measured zone.

## Rerun and recovery

- Each serving run writes a new `export_id` folder, so earlier exports are kept.
- The exports always come from the release the pointer selects. A rerun on the same release gives the same business content, even though the ids and timestamps differ.

## Decision and next step

Serve BI from a fact table with a stated grain (one row per trip) and dimensions with unique keys. Build AI features only from data available at the cutoff, and keep future labels `NULL / UNOBSERVED` until they are observed. Ship each CSV with its contract and manifest so its meaning travels with it. Next step: final project write-up and submission.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
