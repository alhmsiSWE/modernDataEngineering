# Day 3 — Lab 04 evidence notes

## Identity

- Lab: Lab 04 — Delta reliability and corrections (04a transactions, 04b maintenance on copies)
- Run date: 2026-12-01
- Code version: course repository `almiyead-rgb/masar-ai-data-engineering-ksu` (main branch at time of run)
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Java 17.0.19 (OpenJDK), Spark 3.5.8, Delta Lake 3.3.3 (engine info in the Delta history: `Apache-Spark/3.5.8 Delta-Lake/3.3.3`)
- Dataset: `MASAR_SMALL_V1`, manifest hash `20a7e45bed2980b9394c10e8532da3b9f40f614366bb2df26a88610253e768e3`
- Restored from: my own `day02_handoff.zip` on Drive → `RESTORED_IN_SEPARATE_WORKSPACE` (894 files), active root `/content/masar-resume-day03-1hrivcvl`
- Workspace: `outputs/day01_bronze_8dcxs9dm` (the same project, continued from Day 1 and Day 2)
- Reports: `reports/day03_transactions.json`, `reports/day03_maintenance_latest.json`, `outputs/day03_metrics.json`

## What ran

- Setup and restore of my Day 2 handoff (Delta data and logs, not only a pointer).
- Lab 04a `run_transactions_lab`: approved correction, replay, stale (older) revision, same-revision conflict, read of the prior Delta version, and a constraint test on an isolated copy.
- Lab 04b `run_maintenance_lab`: schema change, compaction, delete + RESTORE and VACUUM dry run — all on isolated copies.
- My check (Your turn cell): read the corrected trip `SYN_T0001` from Silver instead of adding the fare difference myself.
- No section skipped. The only errors were the intended rejections, which the lab caught and verified.

## Evidence and interpretation

### 04a — transactions and approved revisions

All six checks returned `true`: `native_correction_matches_source_expectation`, `business_rows_stay_75`, `replay_and_stale_delivery_preserve_values`, `same_revision_conflict_rejected`, `actual_prior_version_read`, `mixed_valid_invalid_batch_rejected_atomically`.

| Step | Delta version | Rows | Business digest (start) | Meaning |
|---|---|---|---|---|
| Before (Day 2 Silver) | 1 | 75 | `0d16e279…` | `SYN_T0001` fare SAR 18.00, source revision 1 |
| After correction | 2 | 75 | `1321d375…` | `SYN_T0001` fare **SAR 23.00**, source revision 2 |

- My check printed: `Corrected trip: SYN_T0001 fare SAR: 23.00`.
- **75 trips stayed 75** (`business_rows_stay_75 = true`): the correction updated one existing row; it did not add a trip.
- The lab compared the whole corrected table with an independent calculation (`native_correction_matches_source_expectation = true`), so the total is **SAR 1,880.60** = 1,875.60 + 5.00, added **once**.
- **Same correction again (replay):** value stays SAR 23.00 — the MERGE only updates `WHEN s.source_revision > t.source_revision`, and 2 is not greater than 2.
- **Older revision (stale, SAR 18.00, revision 1):** ignored — 1 is not greater than 2. Replay and stale delivery left the same business digest as after the correction (`replay_and_stale_delivery_preserve_values = true`).
- **Same revision, different fare (SAR 24.00 probe at revision 2):** stopped *before* MERGE with `Same-revision conflict; no correction was committed`; the table state was unchanged (`same_revision_conflict_rejected = true`).
- **Time travel:** `past_version_read = 1` — reading `versionAsOf 1` returned the original rows (SAR 18.00). Reading history does not change the current table.
- **Rejected write (constraint copy):** an isolated copy got `CHECK (fare_sar IS NOT NULL AND fare_sar >= 0)` and a trip-id check. One append mixed a valid probe and the negative-fare case `SYN_BAD002`; the **whole write was rejected** and the committed copy stayed unchanged (`mixed_valid_invalid_batch_rejected_atomically = true`). This is ACID atomicity: all rows or none.

### 04b — maintenance on isolated copies

All seven checks returned `true`: `unexpected_column_rejected`, `approved_evolution_preserves_business_values`, `compaction_preserves_values`, `delete_affects_copy_only`, `restore_creates_new_commit`, `vacuum_is_non_destructive_dry_run`, `trusted_silver_unchanged`.

- **Schema change:** the first append with the extra column `surcharge_sar` was rejected (schema enforcement). A second append allowed it for that one write with `mergeSchema=true`; the copy kept 75 unique trips (74 null surcharges, one SAR 2.00) and the business values did not change. Global auto-merge stayed off.
- **Compaction (OPTIMIZE):** business values unchanged (`compaction_preserves_values = true`). I record this as a file-layout change only, not a proven speed-up.
- **Delete + RESTORE (recovery copy):**

| Version | Operation | Rows | Business digest (start) |
|---|---|---|---|
| 0 | WRITE (create copy) | 75 | `1321d375…` |
| 1 | DELETE `trip_id = 'SYN_T0001'` (numDeletedRows = 1, numCopiedRows = 74) | 74 | `69ba5ff6…` |
| 2 | RESTORE to version 0 (`readVersion` 1) | 75 | `1321d375…` |

  The restored digest equals version 0 exactly, but RESTORE created a **new** version (2); the version number never goes backwards.
- **VACUUM:** `dry_run_only = true`, `retention_hours = 168`, `candidates = []`, `files_deleted_by_vacuum = 0` — nothing was deleted (new files are younger than the 7-day retention).
- `trusted_silver_unchanged = true`: none of these copy operations touched the continuing Silver table.

### Your turn — `source_revision` vs Delta version

- **`source_revision`** is a *business* number from the data provider: "this is the 2nd approved version of trip `SYN_T0001`". It lives in the row and only changes when the provider sends a new approved value.
- **Delta version** is a *technical* commit number of the table: every write (MERGE, DELETE, RESTORE, OPTIMIZE…) adds one, for any row. In my run Silver went from version 1 to 2 for the correction, while the recovery copy reached version 2 through a delete and a restore — two different meanings of "2".
- So they differ: one table version can contain many trips with different revisions, and a replay can create no business change at all.
- **Condition that allows a newer correction:** the incoming row must have a valid, unique `trip_id` and `source_revision ≥ 1`, and `s.source_revision > t.source_revision`. Equal revision with the same content = replay (no change); equal revision with different content = conflict (rejected); lower revision = stale (ignored).

**Grain:** one Silver row per `trip_id` (75 rows before and after).

**What this proves:** an approved correction is applied exactly once, replays and stale deliveries cannot undo or repeat it, a conflicting payload is stopped before any write, earlier versions stay readable, and a bad write fails atomically.
**What this does not prove:** concurrent writers, broker failover or a crash in the middle of a commit. Scope is one writer and local state.

## Quality risks

1. **Observed — same revision, different value.** The SAR 24.00 probe at revision 2 would silently overwrite SAR 23.00 with a naive MERGE. The pre-check stops it.
2. **Observed — invalid row inside a valid batch.** `SYN_BAD002` (negative fare) caused the whole mixed write to fail. Without the constraint, the bad fare would have been committed next to the valid row.
3. **Observed — unexpected column.** `surcharge_sar` was rejected until explicitly approved for one write; automatic schema evolution could change the table shape unnoticed.
4. **Plausible risk (not observed today) — real VACUUM.** A non-dry-run VACUUM with low retention would delete files needed for time travel and RESTORE.
5. **Plausible risk (not observed today) — adding the difference.** Computing `fare + 5.00` on every delivery would give SAR 28.00 after a replay; setting the approved value by revision avoids this.

## Rerun and recovery

- Rerunning 04a after it has completed re-checks the current corrected table and reuses its report; it does not apply the correction again.
- 04b creates fresh copies on every run, so it never changes the trusted Silver table.
- Recovery path: read an older version with `versionAsOf`, or `RESTORE` to it (creates a new commit). Never edit `_delta_log` or delete Parquet files by hand.

## Decision and next step

Apply corrections only with a revision-aware MERGE (`s.source_revision > t.source_revision`) plus a same-revision conflict pre-check, keep constraints on business rules, and approve schema changes one write at a time. Next (Day 4): streaming with Kafka and quality gates.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
