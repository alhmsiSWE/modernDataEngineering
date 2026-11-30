# Benchmark evidence

## Measurement contract

- **Input:** the same 72 logical trip rows — `trips.csv` vs Delta Bronze trips **version 0** (before the redelivery). Not the current 144-row table.
- **Environment:** Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), PySpark 3.5.8 local mode, delta-spark 3.3.3. Workspace `outputs/day01_bronze_8dcxs9dm`, run on 2026-11-29.
- **Query:** count rows and sum `fare_sar`, then `collect()` (a real action, not a lazy definition).
- **Equal-result test:** both variants must return 72 rows and a fare total of 1794.60 SAR, checked against independent Decimal arithmetic. Source payload hashes must match.
- **Warm-up:** 1 run per variant. **Repeats:** 4 per variant, alternating CSV-first and Delta-first.
- **Caching:** no explicit Spark cache; OS/JVM/metadata caches not controlled.
- **Timing scope:** query construction, planning, execution and collect. Excludes session startup and ingestion.

## Observed values

### Elapsed times (measured, from `reports/benchmark.json`)

| Variant | Median (s) | Min (s) | Max (s) |
|---|---|---|---|
| csv | 0.180 | 0.168 | 0.353 |
| delta_v0 | 1.976 | 1.842 | 2.999 |

Raw samples (s): csv = 0.168, 0.186, 0.174, 0.353 · delta_v0 = 1.897, 1.842, 2.055, 2.999

Checks: `equal_source_populations` true, `query_results_match_oracle` true, `positive_measured_samples` true, `query_plans_saved` true (all required by the notebook's stage validation, which passed). Both variants returned 72 rows and a fare total of 1794.60 SAR.

**Reading:** On this run, the CSV scan was faster: its median was about 0.18 s against about 1.98 s for Delta version 0 (roughly 1.8 s slower, about 11×). Both variants returned the same result (72 rows, fare total 1794.60 SAR). Each variant had one slow outlier (csv 0.353 s, delta 2.999 s), so a single run would be misleading — the median is a better summary. A likely reason Delta is slower here is fixed overhead: before reading the data, Delta must read its transaction log (`_delta_log`) to resolve version 0. With only 72 rows, this fixed cost is larger than the actual data read. This does not show that Delta is slower in general.

### Cost model (hypothetical assumptions — NOT measured, NOT money)

| Scenario | Total |
|---|---|
| Always-on (720 h/month) | 1,460 TU |
| Scheduled (2 h work + 0.25 h startup per day, +30 TU overhead) | 185 TU |
| Difference | +1,275 TU in favour of scheduled |
| Break-even | 23.25 work hours/day |
| Counterexample | at 23.75 h/day scheduled = 1,490 TU → 30 TU more than always-on |

## Limits

- 72 rows on one local machine is far too small to show production scalability or a general speed ranking. Fixed overheads (planning, JVM) dominate at this size.
- A local run says nothing about cloud prices, network/egress costs, or distributed performance.
- Cache effects were not controlled, so this is a repeated-read observation, not a cold-cache test.
- Teaching Units are invented prices for comparing two scenarios fairly; they exclude tax, egress, request fees and real provider pricing.
