# Masar Mini-Lakehouse: Modern Data Engineering for AI Systems
Student: Fahad Abdullah Alanazi.

A five-day data engineering project that takes raw transport data from **raw files to trusted, AI-ready data products**. It is built on a Lakehouse with **Apache Spark, Delta Lake, dbt, Apache Kafka and Great Expectations**, and runs in Google Colab.

> Developed as part of **Modern Data Engineering for AI Systems (SDA-DSC-214)**, using course materials by **Meaad Al-Marri**.
> SDAIA Academy: https://github.com/SDAIAAcademy · #SDAIAAcademy

📄 **Full project write-up (business problem, architecture, run order, results, limits): [student/PROJECT_README.md](student/PROJECT_README.md)**

---

## The problem

**Masar** is a fictional transport company. Its trip, driver and GPS data is synthetic. Before any dashboard or model can trust the numbers, three questions must be answered:

| Question | What goes wrong without engineering |
|---|---|
| **Count:** how many trips happened in each city? | The same file is delivered twice, and late files arrive after the report runs. |
| **Trust:** which fare values are currently approved? | A fare correction must change the value **once**, even if it is delivered again. |
| **Trace:** where did a reported number come from? | Without provenance, no value can be traced back to its file, batch and rule. |

The project answers these questions layer by layer. Each day adds one layer on top of the previous day's saved state.

## Architecture

```mermaid
flowchart LR
    S["Raw sources<br/>trips.csv · drivers · gps_events<br/>(fixed synthetic dataset)"] --> B["BRONZE<br/>Delta, append-only<br/>+ provenance columns"]
    B --> ST["Staging<br/>typed + validated"]
    ST --> SV["SILVER<br/>one row per trip_id<br/>revision-aware MERGE"]
    SV --> D["dbt<br/>source / ref / tests / freshness"]
    SV --> C["Delta correction<br/>MERGE · time travel · RESTORE"]
    K["Kafka topic<br/>GPS events"] --> SS["Structured Streaming<br/>checkpoint · dedup by event_id"]
    C --> GX["Great Expectations gate<br/>quarantine + revalidation"]
    SS --> GX
    GX --> G["GOLD release<br/>8 validated products<br/>pointer moves only after all pass"]
    G --> BI["BI consumer<br/>facts + dimensions"]
    G --> AI["AI consumer<br/>time-aware features<br/>NULL future labels"]
```

| Tool | Role in this project |
|---|---|
| **Apache Spark (PySpark 3.5.8)** | Computes: reads sources, transforms and aggregates. |
| **Delta Lake (3.3.3)** | Manages table state: ACID commits, versions, time travel, MERGE, RESTORE, VACUUM, constraints. |
| **dbt (1.9.8)** | Builds the ELT models with `source()`/`ref()`, data tests, source freshness and an incremental Silver model. |
| **Apache Kafka** | Delivers GPS events as a stream. They are read with Spark Structured Streaming and `trigger(availableNow=True)`, using one checkpoint. |
| **Great Expectations (1.7.0)** | Acts as the quality gate. A failing candidate is never promoted; bad rows are quarantined with reason codes. |
| **Google Colab + Google Drive** | Colab is where computation runs (CPU, Python 3.12, Java 17). Drive keeps each day's full state as a handoff archive. |

## What was built each day

| Day | Labs | What I built | My observed result |
|---|---|---|---|
| 1 | 01 · 02 | Bronze Delta tables with provenance (`_batch_id`, `_source_file`, `_source_sha256`, `_ingested_at`), plus a scan benchmark and a cost model. | **144** receipts → **72** unique trips · 6 drivers · 216 GPS events |
| 2 | 03a · 03b | Typed staging, then a trusted Silver table (one row per `trip_id`) with late data and replay. The same logic is also built in dbt. | **75** trips · **SAR 1,875.60** · dbt phases 72 / 72 / 75 / 75 |
| 3 | 04a · 04b | A fare correction applied once with Delta MERGE, plus history, time travel, RESTORE, VACUUM dry run and OPTIMIZE. | SYN_T0001 fare → **SAR 23.00** · total **SAR 1,880.60** · recovery 75 → 74 → 75 |
| 4 | 05 · 06 | Kafka → Structured Streaming → Delta with dedup by `event_id`, then a GX quality gate with quarantine, plus governance. | **219** transport receipts → **217** unique events · 82 candidate rows → **7** quarantined → **75** approved |
| 5 | 07 · 08 | Eight validated Gold/BI/AI products, a controlled failed candidate with recovery, BI reconciliation, time-aware AI features and CSV exports. | **8/8** products · **75** trips · **SAR 1,880.60** · **217** GPS events · **3/3** NULL future labels |

Every number above comes from my own Colab run. The executed notebooks and the report files under [`student/results/`](student/results) are the evidence, and each value matches the course reference values.

## The eight data products (Day 5)

| Product | One row is… | Rows |
|---|---|---:|
| `gold.zone_hourly_demand` | an observed city and trip-start hour | 75 |
| `gold.driver_daily` | a driver on a local trip-start date | 18 |
| `bi.dim_zone` | a city (a proxy, not a measured zone) | 3 |
| `bi.dim_driver` | a synthetic driver | 6 |
| `bi.dim_date` | an observed local date | 3 |
| `bi.fact_trips` | a unique trip | 75 |
| `ai.zone_hourly_features` | a city, decision cutoff and prediction hour | 3 |
| `ai.zone_hourly_labels` | a city and prediction hour, with a label status | 3 |

Products have different row counts **by design**, because each one has a different grain. Three feature rows does not mean 72 trips were lost.

## Repository structure

```
.
├── README.md                     ← you are here
├── masar_full_pipeline.py        ← the whole project (Labs 01–08 + dbt) in one Python file
├── evidence/full_pipeline/       ← summary + log of a verified one-process run (22/22 match)
├── day01/STUDENT.ipynb           ← executed notebook: Bronze, scan, cost
├── day02/STUDENT.ipynb           ← executed notebook: staging, Silver, dbt
│   └── dbt/                      ← dbt project: models, sources, tests, profile
├── day03/STUDENT.ipynb           ← executed notebook: Delta correction and maintenance
├── day04/STUDENT.ipynb           ← executed notebook: Kafka streaming and GX quality gate
├── day05/STUDENT.ipynb           ← executed notebook: Gold release, BI/AI consumers
└── student/
    ├── PROJECT_README.md         ← final project write-up
    ├── DECISIONS.md              ← architecture decision log (Days 1–5)
    ├── BENCHMARKS.md             ← measured scan times + cost assumptions
    ├── GOVERNANCE.md             ← ownership, lineage, access, retention
    ├── day01 … day05/            ← lab notes (LAB01–LAB08) + daily REFLECTION.md
    └── results/day01 … day05/    ← small evidence: stage reports, metrics, CSV exports
```

## How to run

### Option A: the course route (five daily notebooks)

This is how the project was graded. Each notebook continues from the previous day's saved state.

1. Open `day01/STUDENT.ipynb` in Google Colab. Select **CPU** and **Runtime version 2026.07 (Python 3.12)**. The setup cell installs the pinned packages and Java 17.
2. Run the cells in order. The save cell writes `day01_handoff.zip` to `MyDrive/Masar_Project`.
3. Open the next day's notebook. Its restore cell reads the previous day's handoff from Drive and continues from it.
4. Repeat until Day 5:

```
day01 → day01_handoff.zip → day02 → day02_handoff.zip → day03 → … → day05
```

Never re-run an earlier day on top of state that a later day has already changed.

### Option B: the whole pipeline in one run

[`masar_full_pipeline.py`](masar_full_pipeline.py) runs the eight labs and dbt in dependency order, in one process. It starts from the raw sources in a separate folder, then checks every day's metrics against the course reference values.

In a **new** Colab notebook (CPU, runtime 2026.07):

```python
!git clone -q https://github.com/alhmsiSWE/modernDataEngineering.git
!python modernDataEngineering/masar_full_pipeline.py 2>&1 | tee full_run.log
```

It prints each stage and a final `expected vs observed` table, and saves `full_pipeline_summary.json`. It exits with code `1` if any value differs.

**Verified run (2026-12-03, fresh Colab CPU runtime):** all **22 / 22** metrics across Days 1–5 matched the course reference (`ALL FIVE DAYS MATCH THE REFERENCE`), in **16.8 minutes**. Evidence: [evidence/full_pipeline/full_pipeline_summary.json](evidence/full_pipeline/full_pipeline_summary.json) and the full console log [evidence/full_pipeline/full_run.log](evidence/full_pipeline/full_run.log).

> The log contains a long `CHECK constraint fare_nonnegative ... -5.00` error during Day 3. That is the intended rejected-write test (Delta must refuse a negative fare), not a failure.

## Key engineering decisions

- **Business key ≠ delivery.** `trip_id` identifies a trip, while a Bronze row records an arrival. Bronze keeps both deliveries (144 rows), and Silver keeps one row per trip.
- **Revision-aware MERGE.** An update applies only when `source_revision` is newer, so replays and redeliveries are idempotent.
- **Event identity ≠ transport position.** Kafka `topic+partition+offset` identifies a message, while `event_id` identifies the GPS event. That is why there are 219 receipts but 217 events.
- **Whole-candidate gate.** A candidate that fails GX is never partly promoted. Bad rows are quarantined with reasons, and the rest must pass a new validation.
- **Pointer moves last.** A Gold release becomes visible only after all eight tables validate. A failed candidate leaves the last good release selected.
- **Unknown is not zero.** Future labels stay `NULL` with status `UNOBSERVED`. No model is trained and no accuracy is claimed.

Full reasoning and evidence: [student/DECISIONS.md](student/DECISIONS.md).

## Governance and limitations

- All data is **synthetic** (Masar is fictional). No personal data is used.
- Ownership, lineage, access and retention decisions are recorded in [student/GOVERNANCE.md](student/GOVERNANCE.md).
- This is a **small teaching dataset on a single Colab machine**. It makes no claim about production scale, performance or distributed fault tolerance.
- Benchmark timings are single-machine observations, not speed-up promises ([student/BENCHMARKS.md](student/BENCHMARKS.md)).
- The Gold release protocol is an application-level rule. Each Delta table commits separately, so it is not one global transaction across all eight tables.

## Git workflow

- **One commit per day**, pushed at the end of each lab day, so the history shows the project growing (Day 1 → Day 5).
- **Small evidence only in Git.** Stage reports, metrics and CSV exports go to GitHub. The large Delta state stays in the Drive handoff archives.
- **No secrets in the repository.** Pushes from Colab use a short-lived, fine-grained token for this one repository, entered through `getpass` and never written to a cell or file.
- The executed notebooks keep their outputs, so a reviewer can see the actual run.

## Acknowledgement

Developed as part of **Modern Data Engineering for AI Systems (SDA-DSC-214)**, using course materials by **Meaad Al-Marri**. SDAIA Academy: https://github.com/SDAIAAcademy. #SDAIAAcademy

Based on [the course repository](https://github.com/almiyead-rgb/masar-ai-data-engineering-ksu) and [the original Masar materials](https://github.com/almiyead-rgb/masar-modern-data-engineering).
