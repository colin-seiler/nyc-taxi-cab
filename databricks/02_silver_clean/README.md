# 02 Silver cleaning

## What this stage does and why
Spark reimplements the existing Phase 2 cleaning rules on the full Bronze history and creates a common analysis schema; the original fields remain in Bronze. See existing `src/data_cleaning.py` and `phase2_report.md` for Phase 2 decisions.

To fill: why cleaning is needed before Gold (what bad rows would do to the trends and the model).

## Inputs
Successful stage 01, `run_scope`, `bronze_manifest`, both Bronze tables.

## How it works
Rules: file month, chronological times, positive distance at most 120 miles, duration 1–360 minutes, base fare 0–1000 USD, Yellow Taxi total 0–1000 USD, only Uber/Lyft for HVFHV. Preserve missing passenger counts (not applicable to rideshare), optional tips and other optional fields; keep invalid/missing zone IDs in Silver but exclude from route modeling as needed. No global duplicate deletion because legitimate repeated values are possible; Phase 2 reported no exact duplicates. Failure counts overlap, so never add them to get rows removed. Schema drift handling is in Bronze. Thresholds are practical, not official TLC rules; sensitivity analysis is a future check.

## What we tried
To fill: any rule changes or deviations from Phase 2.

## What worked and what didn't
To fill: failed checks and problems encountered.

## Outputs (tables, counts)
`silver_yellow`, `silver_rideshare`, `quality_yellow`, `quality_rideshare`. Counts include all HVFHV providers in Bronze, unlike Phase 2 profiling which filtered Uber/Lyft first; compare equivalent denominators if reconciling.

To fill: observed counts and runtimes.

## How to reproduce (run order, widgets, dependencies)
Same catalog/schema as stage 01; execute the whole notebook. Validate manifest and Silver counts.
