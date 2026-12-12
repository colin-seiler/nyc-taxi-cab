# 04 Secondary data: NYC daily weather

## What this stage does and why
Adds daily weather at Central Park from Open-Meteo. Weather may help explain usage differences or improve fare estimates. A city-wide weather proxy cannot establish causation.

Adds MSG event data, pulling all data in from a few different sources for use in 06 MSG side.

## Inputs
Stage 03, `taxi_zone_lookup.csv` and `nyc_weather_daily.csv` in `raw_tlc`. The bundled `download_inputs.py --reference-only` requests daily mean temperature (°C) and precipitation (mm) at Central Park coordinates 40.7812, -73.9665 from the Open-Meteo historical archive, local NYC calendar dates 2019-01-31 to 2025-12-31 (previous day included). Reference zones are from TLC. Sources: https://open-meteo.com/en/docs/historical-weather-api and https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page . Open-Meteo provides gridded reanalysis, not airport-specific station observations.

## How it works
Join once per local calendar date, verify no duplicate dates and complete coverage. Retrospective daily rain totals are used for descriptive comparisons only. For modeling, use previous-day weather as a predictor known before departure, not same-day final totals (future information).

## What we tried
We will compare models with and without weather on identical splits.

## What worked and what didn't
MSG data was generally messy, and there was a few issues with pulling data. We had to fix a set of tables, make sure we did not repull headers on repeating data, and make sure we did not include anthem data in our setlist.fm api pull.

## Outputs (tables, counts)
- `ref_zones` feeds gold zone weather with zone names
- `ref_weather` used to add weather to the two gold tables
- `gold_zone_weather` used in AI daily review and 07 use case B for hubs and weather
- `gold_model_weather` used in 05 fare model training

## How to reproduce (run order, widgets, dependencies)
Run the bundled `download_inputs.py --reference-only` from your PC, then upload both CSVs to `raw_tlc`. Record source date, model/API response metadata from the local downloader and attribution.

Run order: `04_secondary_data.py` (weather), then the MSG event notebooks `41_msg_pull_raw_events.py` to `44_msg_gold.py`. 41 needs the setlist.fm key in secret scope `msg_events`. Shared MSG settings (dates, zone, excluded days) are in `databricks/msg_config.py`. Can be run directly in notebooks or run from the pipeline.
