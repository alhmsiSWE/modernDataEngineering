# Day 2 reflection

## Question

Silver contains 75 trips after three late arrivals. If you deliver the same late file again, should Silver contain 78 trips? Explain the key used by your pipeline.

## My first answer

No, Silver stays at 75 trips. My pipeline uses trip_id as the business key. The redelivered late file has the same three trip_ids (SYN_LATE001-003) with identical values, so the Delta MERGE on t.trip_id = s.trip_id finds them already in Silver and inserts nothing. Bronze still records the new delivery as extra receipts (147 to 150), because a receipt is not a new trip. The same-batch retry late_003 was a no-op, and the new delivery late_replay_004 was kept in Bronze but did not change Silver.

## Evidence from my run

Lab 03b scenarios: late_003 gave Bronze 147 / Silver 75; late_replay_004 gave Bronze 150 / Silver 75 / SAR 1875.60. My PySpark check returned {'trips': 75, 'total_fare': Decimal('1875.60')}. dbt phases: 72, 72, 75, 75 (PASSED_DBT_NATIVE).

## What I corrected after discussion

[Add a correction if needed, keeping your first answer.]
