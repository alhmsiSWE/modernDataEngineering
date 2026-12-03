# Day 5 reflection

## Question

Your BI fact table has 75 rows, while the AI feature table has three. Does this show that 72 trips were lost? Explain what a row represents in each table.

## My first answer

No. The two tables have different grains and time windows. bi.fact_trips has one row per trip (75 trips). ai.zone_hourly_features has one row per city for one decision cutoff and one prediction hour (3 cities), and each row summarises the eligible trips completed in the prior 24 hours. Fewer rows comes from aggregation, not lost data: the fact table still reconciles to all 75 trips.

## Evidence from my run

Lab 08 output: fact_grain_75 = true; BI totals Dammam 25 / SAR 670.40, Jeddah 25 / SAR 625.20, Riyadh 25 / SAR 585.00 = 75 trips, SAR 1880.60; completed_trips_24h = [8, 8, 8] at as_of_utc 2026-06-04T03:05:00Z; future label target_trip_count = None with label_status UNOBSERVED.

## What I corrected after discussion

[Add a correction if needed, keeping your first answer.]
