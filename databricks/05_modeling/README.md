# 05 Modeling: base-fare regression

## What this stage does and why
Predicts observed base fare, not total bill. This is a retrospective prototype, not a live Uber/Lyft quote.

To fill: why a fare model is needed for the project question.

## Inputs
`gold_model_weather` from stage 04. Features: provider, pickup/dropoff zones, hour, weekday, month, miles, optional prior-day weather. Distance is observed trip distance as a proxy for known planned route distance; actual duration, fare-derived fields and same-day final weather are excluded.

## How it works
Spark prepares the bounded sample; scikit-learn runs inside the Databricks notebook. Do not convert full history to pandas. Chronological 60/20/20 date split, no test-based tuning. Select by validation MAE; report untouched test MAE, RMSE, R² overall and by provider. The service-balanced sample means overall scores are not market-share-weighted. Rare routes may be poorly represented and the scenario tool varies provider without confirming real-world availability.

## What we tried
Median baseline, Ridge, Random Forest, with/without weather, deeper forest.

To fill: tuning decisions.

## What worked and what didn't
To fill: actual scores, weather vs no weather within each family, why weaker approaches lost. If weather does not help, say so.

## Outputs (tables, counts)
`model_selection` stores split boundaries and winner, `model_metrics` records experiments, `model_scenarios` contains example comparisons, `fare_model.joblib` is saved in the volume.

To fill: run time and sample sizes.

## How to reproduce (run order, widgets, dependencies)
Execute on Databricks serverless with scikit-learn, pandas, numpy and joblib available (install via notebook environment if absent). If memory constrained reduce `sample_per_service` in stage 03 and rerun 03–05.
