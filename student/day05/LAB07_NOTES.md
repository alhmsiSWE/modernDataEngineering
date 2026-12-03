# Day 5 — Lab 07 evidence notes

## Identity

- Lab: Lab 07 — Build a validated serving release, fail a candidate on purpose, recover
- Run date: 2026-12-03
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19, Spark 3.5.8, Delta Lake 3.3.3
- Dataset: `MASAR_SMALL_V1`; inputs = the approved Day 4 snapshots (75 approved trips, 217 distinct GPS events)
- Workspace: `outputs/day01_bronze_8dcxs9dm`. The Day 4 handoff was restored from Drive (`RESTORED_IN_SEPARATE_WORKSPACE`, 1,377 files) into the active root `/content/masar-resume-day05-7cmzdy93`.
- Reports: `reports/day05_recovery.json`, `reports/day05_gold_latest.json` (the reader pointer), `mini_lakehouse/serving_releases/<release>/release.json` (the manifest), and `reports/day05_failures/` (the failed candidate)

## What ran

- `run_recovery_exercise` in one Spark session (`kafka=False`). The Kafka broker from Day 4 was not needed, because Day 5 reads the approved Delta snapshots.
- It ran three builds:
  1. **Release 1** built all eight products, validated them, and only then moved the pointer.
  2. **Candidate 2** failed on purpose after its first table (`fail_after=1`).
  3. **Rebuild** produced a new release from the same inputs.
- No section was skipped and there were no errors.

## Evidence and interpretation

All 4 recovery checks returned `true`:

| Check | Meaning |
|---|---|
| `injected_failure_observed` | Candidate 2 really failed; it was not a silent pass. |
| `previous_release_preserved` | After the failure, the pointer still selected Release 1. |
| `rebuild_has_new_identity` | The rebuild got a new release id, so it is a separate build. |
| `content_equal` | Every table in the rebuild has the same content hash as Release 1. |

**The eight products and their grain** (one row means…):

| Product | One row is | Rows |
|---|---|---:|
| `gold.zone_hourly_demand` | an observed city and trip-start hour | 75 |
| `gold.driver_daily` | a driver on a local trip-start date | 18 |
| `bi.dim_zone` | a city (a proxy, not a measured zone) | 3 |
| `bi.dim_driver` | a synthetic driver | 6 |
| `bi.dim_date` | an observed local date | 3 |
| `bi.fact_trips` | one unique trip | 75 |
| `ai.zone_hourly_features` | a city, decision cutoff and prediction hour | 3 |
| `ai.zone_hourly_labels` | a city and prediction hour, with a label status | 3 |

**How the release protocol works:** pin the inputs → build and validate all eight candidate tables → write `release.json` → move `day05_gold_latest.json` **last**. Readers follow only the pointer and its manifest, never a folder name or the newest timestamp. So the failed candidate's leftover files are on disk, but nobody reads them.

**What this proves:** a half-built release is never visible to readers. A failure after the first table leaves the last good release selected. The rebuild is reproducible, because its content hashes are identical even though its identity and timestamps are new.

**What this does not prove:**
- One atomic transaction across eight tables. Each Delta table commits separately; this is an application-level selection rule.
- A crash test or a distributed load test.
- A fresh-environment validation. The good, fail and rebuild sequence all ran in the same Spark session.

## Rerun and recovery

- The rebuild is compared with **content hashes**, not with timestamps or folder names: the run ids differ, but `content_equal = true`.
- To recover from a bad candidate, keep its files for diagnosis, fix the cause, and build a **new** candidate. The pointer only moves when all eight tables pass.

## Decision and next step

Publish Gold as a versioned release with a manifest and a pointer that moves last, so consumers always read a complete, validated set of products. Next, Lab 08 reads that selected release for BI and AI consumers.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
