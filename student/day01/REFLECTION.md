# Day 1 reflection

## Question

Bronze contains 144 trip receipt rows, but only 72 unique trip IDs. How many business trips do you have, and why should the raw receipt history be retained?

## My first answer

I observed 72 business trips. Bronze has 144 rows because the same trips file was delivered twice, as batch base_001 and batch replay_002. A delivery receipt is not a business trip: trip_id identifies the journey, so the distinct count is 72. I keep all 144 receipts because Bronze must preserve exactly what arrived. The metadata columns show which file, content hash and batch each row came from. A repeated row could be an exact copy, a corrected version or a conflict, so Silver needs this history to apply an explicit rule on trip_id instead of silently dropping rows.

## Evidence from my run

Lab 01 Bronze cell: bronze_trip_receipts = 144, unique_trips = 72; trips Delta table went from version 0 (72 rows) to version 1 (144 rows); the printed table shows SYN_T0001 twice with _batch_id base_001 and replay_002, and the check payloads_and_source_hashes_preserved = true.

## What I corrected after discussion

[Add a correction if needed, keeping your first answer.]
