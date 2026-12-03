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

---

## Decision

**Day 3 — Apply corrections with a revision-aware Delta MERGE; test risky changes only on isolated copies.**

- **Context:** the provider sent an approved correction for `SYN_T0001` (SAR 18.00 → 23.00, source revision 2). The *Trust* question needs the approved value applied exactly once, safe against replays, older revisions and conflicting payloads, with a way to read and recover earlier states.
- **Choice:** `MERGE ... WHEN MATCHED AND s.source_revision > t.source_revision THEN UPDATE`, preceded by checks for unique keys, valid revisions and same-revision conflicts. Delta CHECK constraints for business rules (non-negative fare, trip id present). Schema changes approved per write (`mergeSchema=true` on one append), never globally. Maintenance (OPTIMIZE, DELETE/RESTORE, VACUUM) only on copies; VACUUM as a dry run.
- **Alternative considered:** add the fare difference on each correction message, or overwrite the row with the latest message received.

## Reason and evidence

- **Exactly once:** after the correction, the replay and the stale SAR 18.00 delivery, the business digest stayed the same (`1321d375…`); 75 trips, total SAR 1,880.60 (+5.00 once). Adding differences would give SAR 28.00 after a replay.
- **Conflicts stop early:** the SAR 24.00 probe at the same revision was rejected before MERGE and the table did not change.
- **History is readable:** `versionAsOf 1` returned the original SAR 18.00 rows while current Silver kept SAR 23.00.
- **Atomic writes:** a mixed batch with the negative-fare case `SYN_BAD002` was rejected as a whole on the constrained copy.
- **Safe recovery:** on a copy, 75 → 74 (DELETE) → 75 (RESTORE) with the original digest; RESTORE created version 2, not a rollback of the number. VACUUM dry run deleted 0 files.

## Consequences

- **Complexity:** every correction feed must carry a trustworthy `source_revision`; Delta cannot know which business revision is authoritative.
- **Manual review:** same-revision conflicts stop the write and need a person to decide.
- **Storage:** keeping history (7-day VACUUM retention) costs storage but keeps time travel and RESTORE possible.
- **Scope:** one writer and local state; this does not cover concurrent writers or crashes mid-commit.

**When I would choose a simpler approach instead:** if sources never sent corrections (append-only facts), a plain append with deduplication would be enough and no revision logic would be needed.

---

## Decision

**Day 4 — Count events by `event_id`, keep every Kafka receipt, and approve trips only through a strict whole-candidate quality gate.**

- **Context:** GPS events now arrive through Kafka, where redeliveries and late events are normal, and a new trip batch can contain invalid rows. The *Count* question needs events counted once; the *Trust* question needs invalid trips kept out of Day 5; the *Trace* question needs every message and rejected row to stay explainable.
- **Choice:** Structured Streaming with one checkpoint per query (`availableNow` runs); raw table keyed by `topic + partition + offset`, business events counted by `event_id`. For trips: GX + row policy `MASAR_QUALITY_V1`; a failed candidate is rejected as a whole, bad rows go to a Delta quarantine with root reasons, and the clean subset is revalidated as a new candidate before approval.
- **Alternative considered:** drop duplicate messages at ingestion, and approve the valid rows of a failed batch directly (or filter bad rows silently).

## Reason and evidence

- **Checkpoint:** a restart with the same checkpoint read nothing new (216 → 216).
- **Receipts vs events:** after the replay 218 messages but 216 events; after the late event 219 messages and 217 events (`Distinct business-event keys: 217`). Keeping receipts preserves the audit trail; counting by `event_id` keeps the numbers right.
- **Late event kept:** `SYN_E_LATE001` has an old event time but a new id, so it is a real event.
- **Strict gate:** the 82-row candidate failed; 7 rows were quarantined with 7 different reasons; the rechecked 75 rows passed and equal trusted Silver exactly (SAR 1,880.60).

## Consequences

- **Latency:** approval waits for a second validation of the clean candidate.
- **Storage:** raw receipts and quarantine are kept, which costs storage but makes every decision explainable.
- **Operations:** a non-zero rejected-row rate needs someone (the steward) to investigate the reasons; a rule change needs approval.
- **Scope:** one local broker and bounded GX validation; no multi-node exactly-once guarantee or live alerting.

**When I would choose a simpler approach instead:** for a single, trusted, batch-only source with no redeliveries, a plain batch load with the same quality checks (no streaming or checkpoint) would be enough.

---

## Decision

**Day 5 — Publish Gold as a versioned release of eight products with stated grains, and move the reader pointer only after every product validates.**

- **Context:** BI and AI consumers need trusted products, not raw tables. A report reader must never see a half-built release, and an AI model must never receive information from the future. The *Count* question becomes "trips and fares per city", the *Trust* question becomes "is this the complete, validated release?", and the *Trace* question becomes "which input versions built this product?".
- **Choice:**
  - **Release protocol:** pin the approved Day 4 input versions, build and validate all eight Delta products, write `release.json`, and only then move `reports/day05_gold_latest.json`.
  - **BI:** a fact table at one row per trip, plus dimensions with unique keys. GPS events are counted per trip **before** the join.
  - **AI:** features use only data available at the decision cutoff, and future labels stay `NULL / UNOBSERVED`.
- **Alternative considered:**
  - Overwrite the Gold tables in place, and let readers pick the newest folder.
  - Join raw GPS events directly to trips.
  - Fill unknown future labels with 0.

## Reason and evidence

- **Failure stays safe:** the injected failure was observed, and the previous release stayed selected (`previous_release_preserved = true`). The rebuild has a new identity but equal content hashes (`content_equal = true`).
- **BI reconciles per group:** Dammam 25 / SAR 670.40, Jeddah 25 / SAR 625.20, Riyadh 25 / SAR 585.00, giving **75 trips, SAR 1,880.60**, the same as the approved Day 4 snapshot. `events_aggregated_before_join = true`, so fares are not multiplied by events.
- **Decision time respected:** each feature row has `as_of_utc` 03:05Z, source data available by 03:00Z, `completed_trips_24h = 8` per city, and prediction hour 04:00Z. Each label is `target_trip_count = None` with `label_status = UNOBSERVED` (`labels_not_fabricated = true`).
- **Different grains by design:** 75 fact rows and 3 feature rows. No trips were lost.

## Consequences

- **Storage:** every release and every failed candidate stays on disk for audit, which costs storage.
- **Not one transaction:** each Delta table commits separately. Safety comes from the pointer rule, not from a multi-table transaction.
- **Consumers must read the contract:** a CSV writes NULL as an empty field, and that must not be read as zero.
- **No model accuracy claim:** with no observed labels, a model can be designed but not evaluated yet.

**When I would choose a simpler approach instead:** for one table with one consumer, a single Delta write with constraints would be enough, because Delta already commits one table atomically and no pointer or manifest would be needed.
