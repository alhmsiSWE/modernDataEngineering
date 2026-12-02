# Day 4 — Lab 05 evidence notes

## Identity

- Lab: Lab 05 — Kafka messages, business events and streaming checkpoints
- Run date: 2026-12-02
- Code version: course repository `almiyead-rgb/masar-ai-data-engineering-ksu` (main branch at time of run)
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), Spark 3.5.8, Delta Lake 3.3.3, kafka-python 2.2.15, local Kafka broker target 4.0.2
- Dataset: `MASAR_SMALL_V1`, manifest hash `20a7e45bed2980b9394c10e8532da3b9f40f614366bb2df26a88610253e768e3`
- Restored from: my own `day03_handoff.zip` on Drive → `RESTORED_IN_SEPARATE_WORKSPACE` (1066 files), active root `/content/masar-resume-day04-_q7759p9`
- Workspace: `outputs/day01_bronze_8dcxs9dm` (the same project, continued since Day 1)
- Broker: `STARTED_HEALTHY_LOCAL_BROKER`, `bootstrap_servers = 127.0.0.1:9092` (loopback only, inside this runtime), pid 2578
- Reports: `reports/day04_stream_latest.json` and `reports/day04/<run_id>/consumer_<phase>.json` (the run id, topic `masar-day04-<run_id>` and checkpoint path are recorded there)

## What ran

- Started the local Kafka broker and passed its health check.
- `run_stream_lab`: a **new topic** for this attempt (2 partitions), and **one checkpoint** reused across four phases: `base` → `restart` → `replay` → `late`. Each phase is a Structured Streaming query with `trigger(availableNow=True)` that reads what is available, writes it to a raw Delta table and stops.
- My check (Your turn cell): `event_key = "event_id"`, then counted distinct business-event keys in the event table.
- No section skipped and no errors.

## Evidence and interpretation

All 13 checks returned `true`, including `phase_transport_counts`, `phase_event_counts`, `transport_keys_always_unique`, `restart_same_query_identity`, `restart_new_execution_ids`, `checkpoint_same_for_all_phases`, `actual_checkpoint_files_present`, `producer_consumer_offsets_reconcile`, `source_json_text_preserved`, `event_content_matches_source`, `unique_events_delta_readback`, `all_events_link_to_trusted_trips`, `late_event_retained`.

| Phase | What was published before it | Transport rows (messages) | Unique `event_id` |
|---|---|---|---|
| base | `gps.ndjson` (216 events) | 216 | 216 |
| restart | nothing new — same query, same checkpoint | 216 | 216 |
| replay | `gps_replay.ndjson` (2 events sent again, e.g. `SYN_E0001_0`) | 218 | 216 |
| late | `gps_late.ndjson` (1 new event `SYN_E_LATE001`) | 219 | 217 |

- My check printed `Distinct business-event keys: 217`.
- **Restart:** the count stayed 216. The checkpoint stores which Kafka offsets were already processed, so restarting the same query (`restart_same_query_identity = true`, new execution id) did not read the 216 messages again.
- **Replay:** 2 more *messages* (new offsets) but **no new events** — they repeat existing `event_id`s with the same content. A message receipt is identified by `topic + partition + offset`; a business event by `event_id`. These are different populations.
- **Late event:** `SYN_E_LATE001` has an **event time** of `2026-06-01T06:00:00+03:00` (old) but its **arrival** in Kafka was in the last phase. An old timestamp does not make it a duplicate: it has a new `event_id`, so it is kept (`late_event_retained = true`). No watermark experiment was run.
- **Reconciliation:** every offset acknowledged by the producer appears exactly once in the raw table (`producer_consumer_offsets_reconcile = true`, `transport_keys_always_unique = true`), and every event links to a trusted trip.
- Sample of the event table: `SYN_E0001_0`, `SYN_E0001_1`, `SYN_E0001_2` for `SYN_T0001` at 06:00, 06:04, 06:08 local.

**Grain:** raw table = one Kafka message per row (key `topic, partition, offset`); event snapshot = one business event per `event_id`.

**What this proves:** with a checkpoint, a restarted query continues from where it stopped; redelivered messages are kept as receipts but not counted as new events; a late event is still kept.
**What this does not prove:** exactly-once delivery across a broker failure, multi-node Kafka, watermark-based late handling, or live latency. One local broker, one partition set, one run.

## Quality risks

1. **Observed — counting messages as events.** After replay there were 218 messages but 216 events; a dashboard counting rows of the raw table would overstate GPS activity.
2. **Observed — late data with an old timestamp.** A filter on "recent event time" would drop `SYN_E_LATE001`, which is a real new event.
3. **Plausible risk (not observed today) — reusing a checkpoint with a new topic.** Offsets in the checkpoint would not match the new topic; the lab creates a new topic and checkpoint per attempt to avoid this.
4. **Plausible risk (not observed today) — deleting the checkpoint.** The next run would read all offsets from the beginning again and duplicate the raw table.

## Rerun and recovery

- A new attempt gets a new topic and a new checkpoint; old checkpoints are never attached to a new topic.
- If the Colab VM is deleted the broker is gone; restore the Day 3 handoff and rerun the exercise with its new topic.
- The handoff ZIP carries the Delta tables, reports and Spark checkpoints, not the broker's data volume.

## Decision and next step

Count business events by `event_id`, keep every receipt in the raw table for audit, and keep one checkpoint per query. Next: the quality gate in Lab 06.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
