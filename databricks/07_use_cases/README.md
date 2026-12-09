# 07 Use cases

## What this stage does and why
To fill: one line on why these use cases were picked, and use case C (MSG events).

**A: Which service tends to have lower observed/predicted base fare for similar trips?** Important for a future fare-comparison tool.

**B: How does observed usage mix at JFK, LGA, EWR and Penn/MSG vary across weather and weekday?**

## Inputs
Stages 03–06. A uses `uc_fare_monthly`, `model_metrics`, `model_scenarios`. B uses observed daily completed trips by pickup zone/service and joined weather. Existing model and AI tables provide evidence.

## How it works
**A:** route/time/distance matched cohort means (minimum 30 trips per provider) and the trained model's identical-input scenarios. Cohort average differences weight each matched cohort equally; they are not a population-average treatment effect. A model prediction is not a guaranteed fare; definitions, surcharges, route choice and availability differ. Do not claim that all providers were simultaneously available.

**B:** compare mean daily trips and service shares for wet/dry days within weekdays. This does not measure wait time or supply and has selection/coverage bias. EWR is outside NYC and may be underrepresented; missing zone-days with no observed trips are not treated as confirmed zero. Penn/MSG uses its shared TLC zone, not the individual venue. Use AI-selected anomaly explanations after manual review to help communicate notable observations, not to infer why they occurred. Weather association may be confounded by year/season/events.

## What we tried
A failed cohort threshold is an experiment to document, not a reason to hide data.

To fill.

## What worked and what didn't
To fill: for A, actual dollar differences, model error and limits. For B, real counts, patterns and caveats.

## Outputs (tables, counts)
`uc_matched_fares`, `uc_fare_monthly`, `uc_airport_weather`.

To fill: row counts.

## How to reproduce (run order, widgets, dependencies)
Run after stages 03–06, same catalog/schema.
