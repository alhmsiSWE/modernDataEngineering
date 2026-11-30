# Architecture decision log

## Decision

**Day 1 — Choose a small Lakehouse (Bronze → Silver → Gold on Delta Lake).**

- **Context:** Masar is a transport company with three raw feeds: trips (72), drivers (6) and GPS events (216). The data must answer three questions: *Count* — how many trips per city; *Trust* — which fare is currently approved; *Trace* — can a reported number be followed back to its file, batch and rule. Consumers are city reports (BI) and AI features.
- **Choice:** a Lakehouse — raw files and curated tables in one storage path, with Delta adding transactions and version history.
- **Alternative considered:** a plain data warehouse (load clean, modelled tables only).

## Reason and evidence

- **Keeping raw history matters here.** The trip file was delivered twice: Bronze holds 144 receipts but only 72 distinct `trip_id`. A Lakehouse lets me keep every receipt with its metadata (`_source_file`, `_source_sha256`, `_batch_id`, `_ingested_at`) and still build a trusted Silver table later. This supports the *Trace* question.
- **Mixed formats:** trips/drivers are CSV, GPS events are JSON lines. A lake keeps both formats as they arrived.
- **Corrections:** Delta's transaction log and versions support safe corrections later (Day 3) — this supports the *Trust* question.
- **Compute/storage separation (LO2):** Spark compute can stop when idle while Delta storage keeps the data. Under the course cost model, scheduled compute costs 185 TU/month vs 1,460 TU for always-on (assumptions in `BENCHMARKS.md` / `LAB02_NOTES.md`).

## Consequences

- **Complexity:** more layers and more tools (Spark, Delta, dbt later) than a single warehouse. The team must understand grain and layer responsibilities.
- **Cost:** cheap storage for raw history; compute is paid only while jobs run if scheduled. Scheduling adds startup time and a fixed overhead.
- **Reliability:** Delta gives ACID writes and versions per table, but **not** correctness — a wrong fare is still wrong until Silver/Day 3 rules fix it. Writes to the three tables are separate transactions, not one atomic transaction.
- **Privacy:** Bronze keeps raw data, including GPS locations. On real data this needs access control and a retention rule (the course data is synthetic).

**When I would choose the simpler warehouse instead:** if the sources were already clean, delivered once, in one structured format, and the only consumer were fixed BI reports with no need to keep raw delivery history or serve AI features.

---

## Decision

**Day 2 — Use ELT into a key-based, idempotent Silver table (`trip_id` + Delta MERGE).**

- **Context:** Bronze holds every receipt as delivered (144 after Day 1, 150 after the late batch and its redelivery). The *Count* and *Trust* questions need one reliable row per business trip, with correct types, valid driver relationships and late arrivals included.
- **Choice:** ELT — load raw first (Bronze), then transform inside the Lakehouse: staging for types/cities/timestamps → one candidate per `trip_id` with a fixed precedence order → Delta `MERGE` on `trip_id` that inserts only missing keys. The same rules are also expressed as dbt models and tests.
- **Alternative considered:** ETL (clean before loading, keep only the cleaned rows), or simply appending every batch to Silver and running `dropDuplicates()` afterwards.

## Reason and evidence

- **Raw stays untouched:** staging read Bronze version 1 and did not change it, so the delivery history from Day 1 is still traceable.
- **The key decides the result:** my PySpark check `countDistinct("trip_id")` returned **75** after the replay `late_replay_004`; Bronze grew to 150 but Silver did not.
- **Late data is not lost:** the 3 late June 1 trips were added (72 → 75, +81.00 SAR → 1,875.60). The dbt lookback uses arrival time (`_ingested_at`), not trip date.
- **Deterministic choice:** a fixed ordering plus `row_number() = 1` picks the same receipt every run; all five scenarios matched the independent reference.
- **Two implementations agree:** dbt returned the same phases (72, 72, 75, 75) with status `PASSED_DBT_NATIVE`.

## Consequences

- **Complexity:** more steps (staging, candidates, MERGE) and more checks than a plain append.
- **Strictness:** the pipeline stops on an unknown driver, an invalid value or a same-revision conflict instead of silently dropping rows — safer, but someone must investigate failures.
- **Limit of Day 2:** MERGE only inserts missing keys; it does not update an existing trip. Approved corrections need an explicit revision rule (Day 3).
- **Lookback window:** a change arriving outside the 3-day ingestion window can be missed; an explicit all-history reprocessing path is needed for old corrections.

**When I would choose a simpler approach instead:** if every source delivered exactly once, with no late or corrected records and clean types, a plain append (or full rebuild) of Silver would be enough.
