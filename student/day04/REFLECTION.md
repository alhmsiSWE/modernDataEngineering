# Day 4 reflection

## Question

A candidate contains 82 rows and fails validation because seven rows are invalid. What must happen before the remaining 75 rows can be approved?

## My first answer

The whole 82-row candidate must be rejected first; its valid rows are not approved by that failed run. The seven invalid rows go to a quarantine table with their root reasons, and nothing is promoted. Then the remaining 75 rows become a new, separate candidate and must pass a new validation (GX and the row policy) on their own. Only after that recheck passes, and the contents match trusted Silver, are they written as a new approved snapshot.

## Evidence from my run

Lab 06: mixed_candidate_fails_gx = true and failed_candidate_not_promoted = true; 7 quarantined rows with reasons such as INVALID_FARE (SYN_BAD002, fare -5.00) and UNKNOWN_DRIVER (SYN_BAD003, driver SYN_D999); trusted_and_rechecked_pass_gx = true; Approved rows: 75.

## What I corrected after discussion

[Add a correction if needed, keeping your first answer.]
