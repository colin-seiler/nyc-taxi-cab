# 03 Gold build

## What this stage does and why
Uses Spark aggregations across the entire active history to produce monthly fare/volume trends, hourly usage, daily zone counts and matched route fare summaries. These support the Phase 1 objectives (airport and hotspot usage, neighborhood popularity/cost, and fare comparison).

## Inputs
Both Silver tables, completed stage 02.

## How it works
`fare_per_mile` is total base fare divided by total miles, not the unweighted mean of trip fare/mile. Matched comparisons are still observational. Taxi meter fare and HVFHV base passenger fare are not identical billing definitions; tips/tolls/surcharges are not fully comparable, and wait times are not measured. Model training uses a bounded seeded sample per provider, not a full-data pandas conversion. Sample is approximately random within provider; do not claim population-level representativeness. Zones outside 1–263 are excluded from modeling. Spark random sampling may vary with partition layout.

## What we tried
TLC data is generally straightforward, nothing too crazy was required for this part of the process

## What worked and what didn't
N/A

## Outputs (tables, counts)
- `gold_monthly` feeds trips and fare per month and service, used in 08
- `gold_hourly` feeds trips and fare per weekday, hour, and service, and is not used
- `gold_zone_daily` fedds trips and fare per day, used in our weather process for our AI check.
- `gold_route_fares` feeds trips and mean fare per month per cohort, used in case A cohort matching - `gold_model_sample` feeds a smaple of 30k trips pr service for 04 weather model

We run this notebook in around 20 seconds total. 

## How to reproduce (run order, widgets, dependencies)
Same catalog/schema; run in a notebook after stage 02. Check all three services and month coverage.
