# 07 Use cases

## What this stage does and why

**A: Which service tends to have lower observed/predicted base fare for similar trips?**

Our goal is to really dig in and understand the value of taxis vs rideshares within a bustling area like Manhattan. For the same trip (same month, pickup zone, dropoff borough, hour and half-mile distance band), is the taxi, Uber or Lyft cheaper on base fare? Across all trips the apps look cheaper, but that compares different trips. A rider choosing a service needs the like-for-like answer. Cohorts come from the gold_fare_routes and ref_zones where we have at least 30 trips per service. We use a random forest trained on the gold_model_weather. Across 700k+ matched cohorts uber costs more in 91.6% of them while Lyft costs more in 84.2%. Apps do win in some cohorts in Queens to Manhattan and Queens to Queens, most trips that cross between boroughs or travel great distances. The pooled picture reverses once we take a closer look (Simpson's Paradox). Within Manhattan the taxi is almost always cheaper on base fare while the apps compete on outer-borough routes. Generally the convenience of the apps is what we believe to be the reason of use.

**B: How does observed usage mix at JFK, LGA, EWR and Penn/MSG vary across weather and weekday?**

These are the biggest pickup hubs, and weather is a common reason people give for switching services. It also tests whether the secondary data adds any signal. Daily pickups per zone and service from gold_zone_weather, joined to Open-Meteo daily precipitation for Central Park. A day is wet at 1 mm or more of rain: 897 wet days and 1,629 dry days. There's no model here, and the AI reviews in 06 describe the unusual days. After splitting our data the change in pickups is generally small, and not any sort of indication of any actual change. We learned rain barely changes the mix of services or volumes, we also mainly worked across JFK, LGA, and EWR, large airports where a customer is safe inside and has to travel a long distance. This is a useful negative result, riders generally ignore if there is rain or weather issues.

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
