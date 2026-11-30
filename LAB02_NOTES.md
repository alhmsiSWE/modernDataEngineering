# Day 1 — Lab 02 evidence notes

## Identity

- Lab: Lab 02 — Separate cost assumptions from measurements
- Run date: 2026-11-29
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), PySpark 3.5.8 local mode, delta-spark 3.3.3
- Dataset: `MASAR_SMALL_V1`, manifest hash `20a7e45b...e768e3`
- Workspace: `outputs/day01_bronze_8dcxs9dm`
- Reports: `reports/cost_model_result.json`, `reports/benchmark.json`, saved query plans for `csv` and `delta_v0`, and `outputs/day01_metrics.json`

## What ran

- `cost_report()` — the teaching cost model (always-on vs scheduled).
- `benchmark(spark, SOURCE, WORK, repetitions=4)` — CSV vs Delta version 0 scan on the same 72 rows.
- No section skipped and no errors. `validate_stage_result("lab02_scan", ...)` passed, which requires the checks `equal_source_populations`, `query_results_match_oracle`, `positive_measured_samples` and `query_plans_saved` to all be `true`, 72 population rows and snapshot version 0.

## Evidence and interpretation

### Part A — cost model (hypothetical Teaching Units, not money)

Assumptions: 30 days, 4 cores, 0.50 TU per core-hour, 100 GiB storage at 0.20 TU per GiB-month, 2 work hours/day, 0.25 startup hours/day, 30 TU/month scheduling overhead for the scheduled option.

| | Always-on | Scheduled |
|---|---|---|
| Compute hours / month | 720 | 67.5 |
| Compute | 1,440 TU | 135 TU |
| Storage | 20 TU | 20 TU |
| **Total** | **1,460 TU** | **185 TU** |

- Difference: always-on − scheduled = **+1,275 TU** (scheduled is about 87% cheaper under these assumptions).
- Storage is the same on both sides, so the difference comes only from compute hours and the scheduling overhead.
- **Break-even:** 23.25 work hours per day.
- **Counterexample:** at 23.75 work hours/day, scheduled costs 1,490 TU vs 1,460 TU → scheduled becomes **30 TU more expensive**. If the workload runs almost all day, paying startup + scheduling overhead is no longer worth it.

### Parts B–F — scan comparison

- Question: how long does a simple aggregate (row count + fare total) take on the same 72 logical rows from CSV and from Delta version 0?
- Equal populations check: `equal_source_populations` = true (the stage validation passed)
- Results match expected: `expected_and_observed_aggregate` = 72 rows, 72 non-null fares, fare total **1794.60** SAR
- Warm-up: 1 per variant. Measured: 4 per variant, alternating CSV-first and Delta-first.

| Variant | Median (s) | Min (s) | Max (s) |
|---|---|---|---|
| csv | 0.180 | 0.168 | 0.353 |
| delta_v0 | 1.976 | 1.842 | 2.999 |

Raw samples (s): csv = 0.168, 0.186, 0.174, 0.353 · delta_v0 = 1.897, 1.842, 2.055, 2.999

- Timing scope: query construction, planning, the Spark action and `collect()`. Excludes session startup and ingestion.
- Interpretation: On this run, the CSV scan was faster: its median was about 0.18 s against about 1.98 s for Delta version 0 (roughly 1.8 s slower, about 11×). Both variants returned the same result (72 rows, fare total 1794.60 SAR). Each variant had one slow outlier (csv 0.353 s, delta 2.999 s), so a single run would be misleading — the median is a better summary. A likely reason Delta is slower here is fixed overhead: before reading the data, Delta must read its transaction log (`_delta_log`) to resolve version 0. With only 72 rows, this fixed cost is larger than the actual data read. This does not show that Delta is slower in general.

## What this does not prove

- The cost numbers are arithmetic from stated assumptions, not a cloud bill.
- 72 rows on one Colab machine cannot show production speed, cloud cost or a general rule like "Delta is always faster".
- No explicit Spark cache was used, but OS/JVM/metadata caches were not controlled — this is a repeated-read observation, not a cold-cache test.

## Rerun and recovery

- The benchmark reuses the successful Bronze workspace from Lab 01 and reads Delta **version 0** (72 rows), not the current 144-row table.
- Timings will differ between runs; the aggregate result (72 rows, 1794.60 SAR) must stay the same.

## Decision and next step

Scheduled compute fits Masar's small daily batch workload. I would switch to always-on only if the work approaches the 23.25 hours/day break-even, or if the business needs results with no startup delay.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
