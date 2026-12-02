# Day 4 — Lab 06 evidence notes

## Identity

- Lab: Lab 06 — Reject, quarantine and revalidate (Great Expectations + row policy `MASAR_QUALITY_V1`)
- Run date: 2026-12-02
- Environment: Google Colab CPU runtime (version 2026.07), Python 3.12.13, Spark 3.5.8, Delta Lake 3.3.3, great-expectations 1.7.0, pandas 2.2.3
- Dataset: `MASAR_SMALL_V1`; input = the corrected Day 3 Silver table (75 trips, SAR 1,880.60) + the 7 test rows in `quality_cases.csv`
- Workspace: `outputs/day01_bronze_8dcxs9dm` (active root `/content/masar-resume-day04-_q7759p9`)
- Reports: `reports/day04_quality_latest.json`, GX Checkpoint results and Data Docs for the three cases; candidate path `mini_lakehouse/staging/day04_quality/55c76cdd9d2b4ae997b71efffcd3f6cf`

## What ran

- `run_quality_lab` with three recorded decisions: **trusted** (75 rows), **mixed** (82 rows), **rechecked** (75 rows).
- GX validated a bounded Pandas snapshot (≤ 500 rows) of each candidate; the row policy gave each rejected row its root reason.
- No section skipped and no errors (the pyparsing/utcnow messages are library deprecation warnings, not failures).

## Evidence and interpretation

All 9 checks returned `true`: `trusted_and_rechecked_pass_gx`, `mixed_candidate_fails_gx`, `native_mixed_counts`, `native_reasons_match_reference`, `failed_candidate_not_promoted`, `quarantine_delta_readback`, `approved_readback_same_business_contents`, `source_silver_untouched`, `data_docs_exist_for_all_three_cases`.

| Case | Rows | GX + policy | Result |
|---|---|---|---|
| trusted | 75 | pass | the corrected Day 3 trips are valid |
| mixed | 82 (75 + 7 test rows) | **fail** | whole candidate rejected, not promoted |
| quarantine | 7 | — | written to a Delta quarantine table and read back |
| rechecked | 75 | pass | new candidate → new approved Delta snapshot |

`Approved rows: 75`; the approved business contents equal trusted Silver exactly (`approved_readback_same_business_contents = true`), so the total stays SAR 1,880.60.

### The seven quarantined rows (`rule_version = MASAR_QUALITY_V1`)

| candidate_row | trip_id | reason | what is wrong in `raw_business_json` |
|---|---|---|---|
| 1 | NULL | `MISSING_TRIP_ID` | `trip_id` is null |
| 2 | SYN_BAD002 | `INVALID_FARE` | `fare_sar = -5.00` |
| 3 | SYN_BAD003 | `UNKNOWN_DRIVER` | `driver_id = SYN_D999` is not in the driver dimension (rating and vehicle are null) |
| 4 | SYN_BAD004 | `INVALID_TIMESTAMP` | `start_utc` could not be parsed (null) |
| 5 | SYN_BAD005 | `INVALID_DURATION` | end 03:00Z is before start 11:00Z → `duration_seconds = -28800` |
| 6 | SYN_BAD006 | `INVALID_DISTANCE` | `distance_km = 0.00` |
| 7 | SYN_BAD007 | `INVALID_CITY` | `city` is null (unsupported) |

- The missing trip id stays **null** in quarantine; it is not replaced with an invented id.
- One root defect can trigger several GX expectations, so I count **rejected rows (7)**, not failed assertions.
- **Rejected-row rate of the mixed candidate:** 7 / 82 × 100 = **8.54 %**. The policy rejects the whole candidate even though 91.46 % of rows are valid.

### Your turn — one rule, one rejected record, one monitoring signal

- **Quality rule:** *every trip must belong to a known driver* (`driver_id` must exist in the driver dimension).
- **Rejected record:** `SYN_BAD003` (candidate row 3) has `driver_id = SYN_D999`. That driver does not exist, so `driver_rating` and `vehicle_type` are null after the join. If it were approved, driver-level reports would contain a trip with no driver, and a join to drivers would silently drop it.
- **Monitoring signal that reveals it:** the **rejected-row rate / quarantine volume per candidate** (here 7 of 82 = 8.54 %, expected 0 % for a clean feed), broken down by `reason_codes` — a non-zero `UNKNOWN_DRIVER` count points to the driver dimension being out of date or a bad source id. A second signal is the **orphan rate** of the trip → driver relationship.

**Grain:** one row per trip in every candidate; one row per rejected candidate row in quarantine.

**What this proves:** a failed candidate is never promoted; bad rows are isolated with root reasons; only a separately revalidated candidate is approved, and its contents equal trusted Silver.
**What this does not prove:** distributed validation of large tables (GX ran on a bounded Pandas snapshot), or that the rules cover every possible defect. The exact 75-row requirement belongs to this fixed dataset.

## Quality risks

1. **Observed — approving the "good part" of a failed run.** The 75 valid rows were not approved by the failed mixed run; they were re-validated as a new candidate first.
2. **Observed — one defect, many assertion failures.** Counting failed GX expectations would overstate the number of bad rows.
3. **Observed — null trip id.** Filling it with a made-up id would hide the defect and break uniqueness.
4. **Plausible risk (not observed today) — lowering thresholds to pass.** Relaxing a rule to get a green report would let invalid trips into Gold.

## Rerun and recovery

- The trusted Silver table is never modified by this lab (`source_silver_untouched = true`).
- The failed candidate and its quarantine stay for diagnosis; a rerun creates a new candidate path.
- The fix for a real defect is to correct its cause at the source and validate a **new** candidate — never edit the approved snapshot by hand.

## Decision and next step

Use a strict whole-candidate gate: any failed check blocks the candidate, rejected rows go to quarantine with root reasons, and only a revalidated candidate becomes the approved snapshot used on Day 5.

## Daily question

Keep your daily question answer in `REFLECTION.md` in this same folder. Use this lab note for the evidence and interpretation requested above.
