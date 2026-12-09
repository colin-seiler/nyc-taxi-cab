# 03 Gold build

## What this stage does and why
Uses Spark aggregations across the entire active history to produce monthly fare/volume trends, hourly usage, daily zone counts and matched route fare summaries. These support the Phase 1 objectives (airport and hotspot usage, neighborhood popularity/cost, and fare comparison).

## Inputs
Both Silver tables, completed stage 02.

## How it works
`fare_per_mile` is total base fare divided by total miles, not the unweighted mean of trip fare/mile. Matched comparisons are still observational. Taxi meter fare and HVFHV base passenger fare are not identical billing definitions; tips/tolls/surcharges are not fully comparable, and wait times are not measured. Model training uses a bounded seeded sample per provider, not a full-data pandas conversion. Sample is approximately random within provider; do not claim population-level representativeness. Zones outside 1–263 are excluded from modeling. Spark random sampling may vary with partition layout.

## What we tried
To fill: performance bottlenecks and any tuning.

## What worked and what didn't
To fill.

## Outputs (tables, counts)
`gold_monthly`, `gold_hourly`, `gold_zone_daily`, `gold_route_fares`, `gold_model_sample`.

To fill: actual runtimes, sample counts, and what each table feeds downstream.

## How to reproduce (run order, widgets, dependencies)
Same catalog/schema; run after stage 02. Check all three services and month coverage.
