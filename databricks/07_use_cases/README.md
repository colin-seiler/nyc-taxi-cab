# 07 Use cases

## What this stage does and why

**A: Which service tends to have lower observed/predicted base fare for similar trips?**

Our goal is to really dig in and understand the value of taxis vs rideshares within a bustling area like Manhattan.

**B: How does observed usage mix at JFK, LGA, EWR and Penn/MSG vary across weather and weekday?**

Our goal is to see if we can derive some signal from weather across weekdays at big pickup locations.

## Inputs
Stages 03–06. A uses `uc_fare_monthly`, `model_metrics`, `model_scenarios`. B uses observed daily completed trips by pickup zone/service and joined weather. Existing model and AI tables provide evidence.

## How it works
**A:** route/time/distance matched cohort means (minimum 30 trips per provider) and the trained model's identical-input scenarios. Cohort average differences weight each matched cohort equally; they are not a population-average treatment effect. A model prediction is not a guaranteed fare; definitions, surcharges, route choice and availability differ. Do not claim that all providers were simultaneously available.

**B:** compare mean daily trips and service shares for wet/dry days within weekdays. This does not measure wait time or supply and has selection/coverage bias. EWR is outside NYC and may be underrepresented; missing zone-days with no observed trips are not treated as confirmed zero. Penn/MSG uses its shared TLC zone, not the individual venue. Use AI-selected anomaly explanations after manual review to help communicate notable observations, not to infer why they occurred. Weather association may be confounded by year/season/events.

## What we tried
A failed cohort threshold is an experiment to document, not a reason to hide data. 

## What worked and what didn't
Generally adding rain to our model did not produce much of a verifiable difference in predictability.

## Outputs (tables, counts)
- `uc_matched_fares` one row per matched cohort, used by next table 
- `uc_fare_monthly` per month matched cohort counts and mean uber and lyft gaps
- `uc_airport_weather` mean daily pickups and each services share of the three airports, used in display in 07, 08

## How to reproduce (run order, widgets, dependencies)
Run after stages 03–06, same catalog/schema. In notebook or pipeline.
