# Day 1 — Lab 01 evidence notes

## Identity

- Lab: Lab 01 — From a source file to Bronze
- Run date: 2026-11-29
- Code version: course repository `almiyead-rgb/masar-ai-data-engineering-ksu` (main branch at time of run)
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), PySpark 3.5.8 local mode, delta-spark 3.3.3
- Dataset: `MASAR_SMALL_V1`, manifest hash `20a7e45bed2980b9394c10e8532da3b9f40f614366bb2df26a88610253e768e3` (checked by `require_fixed_dataset` in the setup cell)
- Workspace: `outputs/day01_bronze_8dcxs9dm`

## What ran

- `day01/STUDENT.ipynb`, all cells in order: setup, Drive/workspace, source inspection, business-key task, Bronze ingestion + redelivery + verification.
- Feeds ingested with batch `base_001`: trips, drivers, gps_events.
- Trips ingested a second time with batch `replay_002` (the intentional redelivery).
- No section skipped. The only error was intentional: in the business-key cell I first tried `driver_id`, which raised `AssertionError: Use the trip key before continuing to the next stage.` I then switched back to `trip_id` and the cell passed.

## Evidence and interpretation

**Source inspection** (`reports/source_inspection.json`):
- Counts: 72 trips, 6 drivers, 216 GPS events. All six checks returned `true`.
- No duplicate `trip_id` in the base file, no missing fields, 0 trips without a driver, 0 events without a trip, 0 invalid coordinates, exactly 3 GPS events per trip.

**Business key task:**
- `driver_id` gave **6** distinct values — that is the number of drivers, not trips, because each driver makes many trips. It is the wrong grain for counting trips.
- `trip_id` gave **72** distinct values — one per business journey. This is the trip business key.

**Bronze tables** (`reports/bronze.json` and the Delta read-back):
- Ingestion output: trips `base_001` appended 72 (Delta version 0), drivers `base_001` 6 (version 0), gps_events `base_001` 216 (version 0), trips `replay_002` appended 72 → total 144 (**version 1**).
- All seven verification checks returned `true`: `expected_totals`, `two_trip_deliveries`, `business_trip_count_unchanged`, `initial_snapshot_retained`, `base_csv_columns_are_strings`, `payloads_and_source_hashes_preserved`, `real_delta_files_present`.
- The printed schema shows every trip column as `string` (including `fare_sar` and `start_ts`) — Bronze does not convert types.
- Trips: **144** rows = 72 from `base_001` + 72 from `replay_002`.
- Distinct `trip_id` in Bronze: **72**.
- Drivers: **6**, GPS events: **216** (not redelivered).
- Every row has `_source_file`, `_source_sha256`, `_batch_id`, `_ingested_at`.
- The printed table shows `SYN_T0001`, `SYN_T0002` and `SYN_T0003` each twice: once with `_batch_id = base_001` and once with `replay_002`, both from `_source_file = trips.csv`. The check `payloads_and_source_hashes_preserved = true` confirms both copies carry the same content hash — the same file arrived twice, as two separate deliveries.

**Grain:** one Bronze trip row = one *received record* (a receipt), not one business trip.

**What this proves:** the raw deliveries were preserved exactly, and each row can be traced to its file, its content hash and its delivery run.
**What this does not prove:** that the fares or cities are correct, or which of the two copies is the "real" record. Bronze does not judge business validity — Silver does that on Day 2.

## Quality risks

1. **Observed — inconsistent city labels.** The source has city values with spaces and lower case: `" riyadh "` (4 rows), `" jeddah "` (3), `" dammam "` (3). That is 10 of 72 rows. After trim + title-case they become 24 Riyadh / 24 Jeddah / 24 Dammam. Without cleaning, a "trips per city" report would split each city into two groups. I kept the strings unchanged in Bronze; cleaning belongs to Silver.
2. **Observed — repeated delivery inflates counts.** The same trip file arrived twice, so `count()` on Bronze gives 144, not 72. Any report that counts Bronze rows directly would double the trips and the revenue.
3. **Plausible risk (not observed today) — fan-out on join.** Joining trips to GPS events (3 per trip) turns one trip into 3 rows; summing `fare_sar` after that join would triple-count revenue.
4. **Plausible risk (not observed today) — a later delivery that is a revision, not a copy.** A redelivered `trip_id` could carry a corrected fare. A blind "drop duplicates" would keep the wrong version. A deduplication rule must decide by business key and arrival order.

## Rerun and recovery

- Re-running the notebook top-to-bottom creates a new workspace under `outputs/`; it never edits `data/` or deletes earlier attempts.
- Re-running the setup with an existing Bronze run reuses it instead of ingesting again.
- Ingesting with the same batch ID twice is rejected by the lab's guard (single-writer protection, not a distributed exactly-once guarantee).
- Timestamps like `_ingested_at` change between runs; the content (`_source_sha256`, counts) stays the same.

## Decision and next step

Use `trip_id` as the trip business key. Keep all 144 receipts in Bronze, and let Silver choose one trusted record per `trip_id` with an explicit rule. One observed limitation: the city labels need normalization in Silver before any per-city report.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
