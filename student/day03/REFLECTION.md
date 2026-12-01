# Day 3 reflection

## Question

A fare was corrected from SAR 18 to SAR 23. If the same approved revision arrives again, should it become SAR 28? Explain why.

## My first answer

No, it must stay SAR 23.00. The correction sets the approved value by revision, it does not add the SAR 5.00 difference. The MERGE only updates a trip when s.source_revision > t.source_revision. The same approved revision (2) arriving again is a replay: 2 is not greater than 2, so nothing changes, and the trip count stays 75. An older revision (1, SAR 18.00) is also ignored, and a different fare with the same revision is rejected as a conflict before any write.

## Evidence from my run

Lab 04a: Corrected trip SYN_T0001 fare SAR 23.00; Silver went from Delta version 1 to 2 with 75 rows; after the replay and the stale delivery the business digest stayed 1321d375... (check replay_and_stale_delivery_preserve_values = true); past_version_read = 1 still showed SAR 18.00.

## What I corrected after discussion

[Add a correction if needed, keeping your first answer.]
