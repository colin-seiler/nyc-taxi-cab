# 02 Silver cleaning

## What this stage does and why
Spark reimplements the existing Phase 2 cleaning rules on the full Bronze history and creates a common analysis schema; the original fields remain in Bronze. See existing `src/data_cleaning.py` and `phase2_report.md` for Phase 2 decisions.

The purpose of implementing a silver 'cleaning' layer is quite simple. We want to work through and process our dirty bronze data into a layer that maintains as much of the source truth as possible while being easily changeable and moldable for gold. This is because gold is generally built on the basis of being served per use, so we can just pull our cleaned data and aggregate it as required.

## Inputs
Successful stage 01, `run_scope`, `bronze_manifest`, both Bronze tables.

## How it works
Rules: file month, chronological times, positive distance at most 120 miles, duration 1–360 minutes, base fare 0–1000 USD, Yellow Taxi total 0–1000 USD, only Uber/Lyft for HVFHV. Preserve missing passenger counts (not applicable to rideshare), optional tips and other optional fields; keep invalid/missing zone IDs in Silver but exclude from route modeling as needed. No global duplicate deletion because legitimate repeated values are possible; Phase 2 reported no exact duplicates. Failure counts overlap, so never add them to get rows removed. Schema drift handling is in Bronze. Thresholds are practical, not official TLC rules; sensitivity analysis is a future check.

## What we tried
This process is relatively straightforward, we do general data science cleaning explained above. All of this was pulled directly from our previous process built for phase 2.

## What worked and what didn't
We did not encounter many problems, but we did encounter minor schema mismatches and different dtypes. The dtypes were only same data types in 64 or 32 bits mismatching.

## Outputs (tables, counts)
`silver_yellow`, `silver_rideshare`, `quality_yellow`, `quality_rideshare`. Counts include all HVFHV providers in Bronze, unlike Phase 2 profiling which filtered Uber/Lyft first; compare equivalent denominators if reconciling.

Our runtimes were about 5 minutes in total for all the files, showcasing the speed that databricks is generally able to work with. Our outputs are shown in our notebook file for each seperate file.

## How to reproduce (run order, widgets, dependencies)
Same catalog/schema as stage 01. Execute the whole notebook. Validate manifest and Silver counts.