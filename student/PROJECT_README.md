# My Masar Mini-Lakehouse project

**Student:** Fahad Alanazi ([alhmsiSWE](https://github.com/alhmsiSWE)), Software Engineering, King Saud University
**Repository:** https://github.com/alhmsiSWE/modernDataEngineering

## Course credit

Developed as part of **Modern Data Engineering for AI Systems (SDA-DSC-214)**, using course materials by **Meaad Al-Marri**. [SDAIA Academy](https://github.com/SDAIAAcademy). #SDAIAAcademy

Based on [the course repository](https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu) and [the original Masar materials](https://github.com/almiyead-rgb/masar-modern-data-engineering).

**My implementation:** I built the full Mini-Lakehouse across Labs 01–08 in Google Colab, from raw files to eight validated BI/AI products. Each day continued from my own saved state, and every lab ran on the real engines: Spark, Delta Lake, dbt, Kafka and Great Expectations. I recorded my observations, decisions and evidence in the notes linked below. I also added [`masar_full_pipeline.py`](../masar_full_pipeline.py), which runs all eight labs and dbt in dependency order in one process and checks the results against the course reference values.

## Business problem

Masar is a fictional transport company with trips, drivers and GPS events. Its reports can disagree for three reasons:

- **Repeated deliveries:** the same `trips.csv` arrived twice. Counting rows would report 144 trips instead of 72, because a delivery receipt is not a business trip.
- **Late data:** late trips and late GPS events arrive after the first load. A report that runs too early is incomplete; a report that appends blindly double-counts replays.
- **Fare corrections:** a corrected fare (`SYN_T0001`) must change the value **once**, even if the correction is delivered again. Otherwise the total drifts.

My project answers three questions: **Count** (how many trips per city), **Trust** (which fares are currently approved) and **Trace** (where every number came from). It supplies:

- **Bronze** with full provenance.
- **Silver**: one trusted row per trip.
- A **corrected, versioned Silver** with history.
- A **unique-event** table from Kafka.
- A **quality-approved** trip snapshot.
- **Eight data products**: Gold aggregates, a BI star schema, and AI features and labels, exported as CSV with their contracts.

## Architecture

```
raw files (fixed synthetic dataset)
  → Bronze (Delta, append-only, + _batch_id/_source_file/_source_sha256/_ingested_at)
  → Staging (typed, validated) → Silver (one row per trip_id, revision-aware MERGE) ← dbt models + tests
  → Delta correction (MERGE, history, time travel, RESTORE, VACUUM dry run, OPTIMIZE)
Kafka GPS topic → Structured Streaming (checkpoint, dedup by event_id) → unique events
  → Great Expectations gate (whole-candidate reject, quarantine with reasons, revalidation)
  → Gold release (8 products, manifest, pointer moves last) → BI consumer + AI consumer + CSV exports
```

| Component | Role |
|---|---|
| **Spark (PySpark 3.5.8)** | All computation: reading, transforming, joining, aggregating, streaming. |
| **Delta Lake (3.3.3)** | Table state: ACID commits, versions, time travel, MERGE, RESTORE, CHECK constraints, schema evolution, VACUUM. |
| **dbt (1.9.8, dbt-spark)** | ELT models with `source()`/`ref()`, data tests, source freshness, and an incremental Silver model with a lookback on `_ingested_at`. |
| **Kafka** | A local broker delivers GPS events. Spark reads them with one checkpoint and `trigger(availableNow=True)`. |
| **Great Expectations (1.7.0)** | The quality gate before approval, with row policy `MASAR_QUALITY_V1`. |

**Where computation runs:** a Google Colab CPU runtime (Python 3.12.13, Java 17, Spark `local[2]`).

**Where the recovery copy is kept:** each day's full state (Delta files, logs, checkpoints, reports, dbt workspace) is saved as `dayNN_handoff.zip` in my Google Drive (`MyDrive/Masar_Project`). Only small evidence files go to GitHub.

Architecture decisions with evidence: [DECISIONS.md](DECISIONS.md). Scan timings and cost assumptions: [BENCHMARKS.md](BENCHMARKS.md).

## How to run

**Course code version:** [`almiyead-rgb/masar-ai-data-engineering-ksu`](https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu) (`main`). The full-pipeline file pins commit `e5d3d6977e9ae159b2df23e6d41625fd1029131f`.

**Environment record:** Colab runtime 2026.07, CPU, Python 3.12.13, Java 17. Pinned packages:

- pyspark 3.5.8
- delta-spark 3.3.3
- dbt-core 1.9.8 and dbt-spark 1.9.1
- great-expectations 1.7.0
- pandas 2.2.3
- kafka-python 2.2.15

The setup cell writes the full environment record to `outputs/runtime_preflight.json`.

**Run order (the graded route):** run the five notebooks in order. Each one restores the previous day's handoff before continuing.

| Day | Notebook | Restores | Saves |
|---|---|---|---|
| 1 | [day01/STUDENT.ipynb](../day01/STUDENT.ipynb) | — (new project) | `day01_handoff.zip` |
| 2 | [day02/STUDENT.ipynb](../day02/STUDENT.ipynb) | `day01_handoff.zip` | `day02_handoff.zip` |
| 3 | [day03/STUDENT.ipynb](../day03/STUDENT.ipynb) | `day02_handoff.zip` | `day03_handoff.zip` |
| 4 | [day04/STUDENT.ipynb](../day04/STUDENT.ipynb) | `day03_handoff.zip` | `day04_handoff.zip` |
| 5 | [day05/STUDENT.ipynb](../day05/STUDENT.ipynb) | `day04_handoff.zip` | `day05_handoff.zip` |

**How to restore and continue:**

1. Open the next day's notebook and select the runtime (CPU, 2026.07).
2. Run the setup cell.
3. Run the restore cell and allow Drive. It reads `dayNN_handoff.zip` from `MyDrive/Masar_Project` and restores it into a separate workspace (`RESTORED_IN_SEPARATE_WORKSPACE`), leaving the old work untouched. My workspace stayed `outputs/day01_bronze_8dcxs9dm` for all five days.
4. If Drive is unavailable, upload the ZIP to `/content` with its original name and rerun the cell.

Never rerun an earlier day over state that a later day has already changed.

**One-process alternative:** in a new Colab notebook, run the two lines below. The script works in its own folder, runs Labs 01–08 and dbt in order, and prints an expected-vs-observed table.

```
!git clone -q https://github.com/alhmsiSWE/modernDataEngineering.git
!python modernDataEngineering/masar_full_pipeline.py
```

I ran it once in a fresh Colab runtime on 2026-12-03. All 22 metrics from Days 1–5 matched the reference values in 16.8 minutes ([summary](../evidence/full_pipeline/full_pipeline_summary.json), [log](../evidence/full_pipeline/full_run.log)).

## My observed results

| Stage | My observed result | Evidence path |
|---|---|---|
| Bronze | **144** trip receipts (two deliveries: `base_001` + `replay_002`), **72** unique `trip_id`, 6 drivers, 216 GPS events. All four provenance columns are filled. | [day01/LAB01_NOTES.md](day01/LAB01_NOTES.md) · `results/day01/bronze.json` · `results/day01/day01_metrics.json` |
| Silver and dbt | **75** trips, **SAR 1,875.60** (after the late trips and a replay). Bronze grew to 150 receipts. dbt phases **72 / 72 / 75 / 75**; all tests and freshness checks passed. | [day02/LAB03_NOTES.md](day02/LAB03_NOTES.md) · `results/day02/day02_metrics.json` · `results/day02/<workspace>/reports/dbt_attempt.json` |
| Delta correction | `SYN_T0001` fare corrected once to **SAR 23.00**, giving a total of **SAR 1,880.60** with 75 trips. Time travel read the old version, RESTORE recovered 75 → 74 → 75, and the VACUUM dry run listed 0 files. | [day03/LAB04_NOTES.md](day03/LAB04_NOTES.md) · `results/day03/day03_metrics.json` · `…/reports/day03_transactions.json` |
| Streaming and quality | **219** Kafka transport receipts gave **217** unique events (by `event_id`); a checkpoint restart read nothing new. The 82-row candidate failed GX, **7** rows were quarantined with reasons (rejected-row rate 8.54%), and **75** rechecked rows were approved (SAR 1,880.60). | [day04/LAB05_NOTES.md](day04/LAB05_NOTES.md) · [day04/LAB06_NOTES.md](day04/LAB06_NOTES.md) · `results/day04/day04_metrics.json` · `…/reports/day04_quality_latest.json` |
| AI/BI and final release | **8/8** products validated (16/16 checks). A controlled failure left the previous release selected, and the rebuild had equal content. BI: Dammam 25 / 670.40, Jeddah 25 / 625.20, Riyadh 25 / 585.00, giving **75 trips, SAR 1,880.60**; **217** GPS events counted per trip before the join. AI: `completed_trips_24h` = 8 per city at cutoff 03:05Z; **3/3** labels `NULL / UNOBSERVED`. | [day05/LAB07_NOTES.md](day05/LAB07_NOTES.md) · [day05/LAB08_NOTES.md](day05/LAB08_NOTES.md) · `results/day05/day05_metrics.json` · `…/reports/day05_recovery.json` · `…/reports/day05_serving_latest.json` |

All values match the course reference values in `expected/day01.json` … `expected/day05.json`.

## Five daily reflections

| Day | Question (short) | My answer |
|---|---|---|
| 1 | 144 receipts but 72 trip IDs: how many trips, and why keep the receipts? | [day01/REFLECTION.md](day01/REFLECTION.md) |
| 2 | The same late file again: should Silver have 78 trips? | [day02/REFLECTION.md](day02/REFLECTION.md) |
| 3 | The same approved fare revision again: should SAR 23 become SAR 28? | [day03/REFLECTION.md](day03/REFLECTION.md) |
| 4 | 82 rows with 7 invalid: what must happen before 75 are approved? | [day04/REFLECTION.md](day04/REFLECTION.md) |
| 5 | 75 fact rows vs 3 feature rows: were trips lost? | [day05/REFLECTION.md](day05/REFLECTION.md) |

Each file keeps my first answer, the evidence from my own run, and a section for any later correction.

## Governance and limitations

**Synthetic data and purpose:**
- All data is the course's synthetic `MASAR_SMALL_V1` dataset (manifest hash checked at every setup), and no real people are involved.
- It is used only for learning ingestion, quality, traceability and AI/BI serving in this course.

**Ownership, lineage, access and retention:** these are recorded in [GOVERNANCE.md](GOVERNANCE.md).
- **Roles:** owner, operator, steward and consumer.
- **Lineage:** from source file to Bronze, Silver, quarantine or approved snapshot, then to Gold.
- **Access:** intended access per layer.
- **Retention and erasure:** retention versus erasure, with the VACUUM and handoff-copy limits.

**Executed controls:**
- provenance columns and source hashes;
- revision-aware MERGE;
- CHECK constraints and rejected writes;
- Kafka checkpoint and event dedup;
- the GX gate with quarantine and revalidation;
- a release manifest with a pointer that moves last;
- reconciliation checks;
- no credentials in the repository.

**Design decisions only (not implemented):** user authentication, TLS, multi-user and row-level access policies, live alerting, and an organizational retention schedule.

**Limits:**
- **Scale:** a small fixed dataset on one Colab machine, so there is no claim of production scale, distributed fault tolerance or performance.
- **Releases:** each Delta table commits separately. The Gold release safety is an application-level pointer rule, not one transaction across eight tables.
- **AI:** the future target is unobserved, so **no model was trained and no accuracy is claimed**. Unknown labels stay NULL and are never zero.
- **BI:** the city is a proxy, not a measured zone. "Hourly demand" means observed trip starts, not all customer requests.
- **Unfinished steps:** none. All eight labs and five reflections are complete.

## Final version

- **Repository URL:** https://github.com/alhmsiSWE/modernDataEngineering
- **Branch:** `main`
- **Commit SHA:** given in my private submission message. A commit cannot contain its own SHA, so the final SHA is the latest commit on `main` at submission time.
