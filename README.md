# nyc-taxi-cab
NYC Taxi Cab Data Science Project for UB 587

# NYC Yellow Taxi Trip Analysis

EAS 587 - Data-Intensive Computing

## Phase 3 Overview

Each part of the Phase 3 overview can piecewise be found in each individual README in the databricks folder.

### Quick start
1. In Databricks, pick a Unity Catalog catalog you can write to. Import this repository as a Git folder, or import the notebooks one by one. The `.py` files start with `# Databricks notebook source`, so Databricks opens them as notebooks. Attach serverless compute and run `databricks/01_bronze_ingest/01_bronze_ingest.py`. It creates the schema `taxi_phase3` and the volume `raw_tlc`, and downloads the TLC files for 2019-02 to 2025-12 into the volume. You can also create a job within databricks, attaching jobs and tasks in the process
2. If the download fails, run `python download_inputs.py` on your own computer. It saves the trip files, the TLC zone lookup and the daily weather CSV to `phase3_inputs/`. Upload them to `raw_tlc` (Catalog, your catalog, `taxi_phase3`, `raw_tlc`, Upload), set the `download_if_missing` widget to `no` and rerun stage 01. If the trip files downloaded fine, `python download_inputs.py --reference-only` fetches only the two CSVs that stage 04 needs. Raw data never goes to GitHub.
3. Run stages 02 to 08 in order with the same catalog and schema, either notebook by notebook or through the pipeline job in Jobs & Pipelines. Each stage overwrites its tables, so two people should not run into the same schema at once. Stage 04's MSG notebooks need a setlist.fm API key in secret scope `msg_events` under the name `setlistfm_api_key`. Stage 05 needs scikit-learn and joblib alongside numpy and pandas. Stage 06 needs access to an `ai_query` endpoint; the default is `system.ai.gpt-oss-20b`, set in `databricks/msg_config.py`. Rerun every stage after changing the month range.

### Run order and outputs
| Stage | Notebooks | Tables and files produced |
|---|---|---|
| 01_bronze_ingest | `01_bronze_ingest.py` | `bronze_yellow`, `bronze_rideshare`, `bronze_manifest`, `run_scope`, original Parquet files in `raw_tlc` |
| 02_silver_clean | `02_silver_clean.py` | `silver_yellow`, `silver_rideshare`, `quality_yellow`, `quality_rideshare` |
| 03_gold_build | `03_gold_build.py` | `gold_monthly`, `gold_hourly`, `gold_zone_daily`, `gold_route_fares`, `gold_model_sample` |
| 04_secondary_data | `04_secondary_data.py`, then `41_msg_pull_raw_events.py` to `44_msg_gold.py` | `ref_zones`, `ref_weather`, `gold_zone_weather`, `gold_model_weather`; MSG events: `bronze_knicks`, `bronze_rangers`, `bronze_big_east`, `bronze_ncaa`, `bronze_ufc`, `bronze_concerts`, `silver_msg_events`, `gold_msg_hourly`, `gold_msg_days` |
| 05_modeling | `05_modeling.py` | `model_metrics`, `model_selection`, `model_scenarios`, `fare_model.joblib` in `raw_tlc` |
| 06_ai_query | `06_ai_query.py`, then `61_msg_reference_profiles.py` to `63_msg_ai_query.py` | `ai_inputs`, `ai_v1_raw`, `ai_v2_raw`, `ai_v1_review`, `ai_v2_review`, `ai_prompt_metrics`, `ai_selected_review`; MSG: `gold_msg_profiles`, `gold_msg_baseline`, `gold_msg_prompts`, `gold_msg_prompt_formats`, `gold_msg_ai_raw`, `gold_msg_ai_review` |
| 07_use_cases | `07_use_cases.py` | `uc_matched_fares`, `uc_fare_monthly`, `uc_airport_weather` |
| 08_dashboard_results_story | `08_dashboard_results_story.py` | results tables and the presentation figures, shown inline |

### Sources
- TLC trip records (Yellow Taxi and HVFHV) and the taxi zone lookup: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Daily weather for Central Park (mean temperature and precipitation), Open-Meteo historical archive: https://open-meteo.com/en/docs/historical-weather-api
- MSG events, pulled in `41_msg_pull_raw_events.py`:
  - Knicks games, Basketball Reference: https://www.basketball-reference.com/teams/NYK/
  - Rangers games, NHL schedule API: https://api-web.nhle.com/v1/club-schedule-season/NYR/
  - Big East and NCAA men's basketball tournaments, Wikipedia: https://en.wikipedia.org/wiki/Big_East_men%27s_basketball_tournament and https://en.wikipedia.org/wiki/NCAA_Division_I_men%27s_basketball_tournament
  - UFC events, Wikipedia: https://en.wikipedia.org/wiki/List_of_UFC_events
  - Concerts at MSG, setlist.fm API (needs a key): https://api.setlist.fm/docs/1.0/index.html
- Databricks `ai_query`: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query
- Databricks Free Edition limits: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

## Phase 2 Overview

This project analyzes NYC Yellow Taxi trip data, with support for High Volume For-Hire Vehicle (rideshare: Uber/Lyft) trip data as well.

For Phase 2, we processed the full 2025 year across both datasets:
- Profiled the raw files
- Cleaned invalid and extreme records
- Created analysis-ready features
- Performed exploratory data analysis (EDA)
- Produced first analytics results
- Generated visualizations for major findings

The Yellow Taxi dataset originally contained 48,722,602 records across 12 files (January-December 2025). After cleaning, 44,025,133 records remained, removing 4,697,469 records (9.64%).

The rideshare dataset originally contained 243,589,684 records across 12 files (January-December 2025). After cleaning, 243,513,002 records remained, removing 76,682 records (0.03%).

The pipeline can process Yellow Taxi data, rideshare data, or both, through command-line arguments.

## Project Structure

```text
nyc-taxi-cab/
├── data/
│   ├── raw/
│   │   ├── yellow/
│   │   │   └── yellow_tripdata_2025-01.parquet
│   │   └── rideshare/
│   │       └── fhvhv_tripdata_2025-01.parquet
│   ├── reference/
│   │   └── taxi_zone_lookup.csv
│   ├── profiles/
│   │   ├── yellow_cab_profile.parquet
│   │   └── rideshare_profile.parquet
│   ├── processed/
│   │   ├── yellow/
│   │   │   └── yellow_tripdata_2025-01_clean.parquet
│   │   └── rideshare/
│   │       └── fhvhv_tripdata_2025-01_clean.parquet
│   ├── analytics/
│   │   ├── yellow/
│   │   └── rideshare/
│   ├── cleaning_results_yellow.txt
│   ├── cleaning_results_rideshare.txt
│   ├── analytics_results_yellow.txt
│   └── analytics_results_rideshare.txt
├── figures/
│   ├── phase2/
│   └── presentation/
├── notebooks/
│   └── phase2_analysis.ipynb
├── src/
│   ├── analytics.py
│   ├── data_access.py
│   ├── data_cleaning.py
│   ├── data_profile.py
│   ├── data_sampling.py
│   └── pipeline.py
├── Phase_1_Report.pdf
├── phase2_report.md
├── requirements.txt
├── .gitignore
└── README.md
```

## Dataset

Dataset: NYC Yellow Taxi Trip Records and High Volume For-Hire Vehicle (rideshare) Trip Records
Period: 2025

The raw dataset is not included in the GitHub repository because of its size.

Raw files can be downloaded automatically by passing `--download_files` to the pipeline (see below), or downloaded manually from the NYC Taxi & Limousine Commission Trip Record Data page.

Place manually downloaded files here:

```text
data/raw/yellow/yellow_tripdata_2025-01.parquet
data/raw/rideshare/fhvhv_tripdata_2025-01.parquet
```

The years that are downloaded and processed are controlled by the `YEARS` list in `src/data_access.py`, currently set to 2025.

## Environment Setup

Create a virtual environment:

```bash
python -m venv .venv
```

Activate it in Git Bash on Windows:

```bash
source .venv/Scripts/activate
```

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

## Recommended Entry Point

Run the main Phase 2 processing pipeline with:

```bash
python src/pipeline.py --yellow_taxi
```

`pipeline.py` accepts the following arguments:

| Argument | Description |
| --- | --- |
| `--download_files` | Download raw files before running the pipeline |
| `--yellow_taxi` | Process yellow taxi data |
| `--rideshare` | Process rideshare (FHVHV) data |
| `--delete_raw` | Delete each raw file once its processed/cleaned file has been written |

At least one of `--yellow_taxi` or `--rideshare` must be passed. For example:

```bash
python src/pipeline.py --yellow_taxi --rideshare --download_files
python src/pipeline.py --rideshare --delete_raw
```

The pipeline downloads raw files if requested, then runs profiling, cleaning, and analytics in sequence for each selected dataset.

## Running the Project

### 1. (Optional) Download Raw Files

```bash
python src/data_access.py
```

This scrapes the NYC TLC Trip Record Data page for the years configured in `YEARS` (currently 2025), and downloads the matching Yellow Taxi parquet files along with the taxi zone lookup table into `data/raw/yellow/` and `data/reference/`. This step also runs automatically when `--download_files` is passed to `pipeline.py`.

### 2. Profile the Raw Data

```bash
python src/data_profile.py
```

This checks schema, missing values, unique values, duplicates, numeric distributions (including p25/median/p75/p90/p95/p99), and potential data quality issues, for each raw file found in `data/raw/yellow/` or `data/raw/rideshare/`. Results are saved to:

```text
data/profiles/yellow_cab_profile.parquet
data/profiles/rideshare_profile.parquet
```

### 3. Clean and Process the Data

```bash
python src/data_cleaning.py
```

Each raw file is cleaned and saved to:

```text
data/processed/yellow/yellow_tripdata_2025-01_clean.parquet
data/processed/rideshare/fhvhv_tripdata_2025-01_clean.parquet
```

Main cleaning rules:
- Pickup date restricted to each file's own year-month
- Trip distance > 0 and <= 120 miles
- Trip duration between 1 and 360 minutes
- Fare amount between $0 and $1,000
- Total amount between $0 and $1,000 (yellow taxi only)
- Dropoff time must be later than pickup time
- Rideshare trips are restricted to Uber (HV0003) and Lyft (HV0005)

A per-file cleaning summary, including counts of why rows were removed, is written to `data/cleaning_results_yellow.txt` and `data/cleaning_results_rideshare.txt`.

### 4. Run Analytics

```bash
python src/analytics.py
```

The analytics include year-by-year summaries, hourly demand, weekday demand, payment or company summaries, distance groups, pickup/dropoff activity by location, passenger counts, and correlations. Results are written to `data/analytics_results_yellow.txt` and `data/analytics_results_rideshare.txt`, with each individual table also saved as its own Parquet file under:

```text
data/analytics/yellow/
data/analytics/rideshare/
```

## Scalable Processing

The project uses Polars and Parquet files for scalable processing. Polars lazy scanning is used during profiling, cleaning, and analytics so transformations can be optimized before execution. The pipeline is driven by command-line arguments so it can scale to additional years or datasets (yellow taxi and/or rideshare) without changing the underlying scripts.

## Phase 2 Results

### Yellow Taxi (2025, 12 files)
- Original records: 48,722,602
- Cleaned records: 44,025,133
- Removed records: 4,697,469
- Removed: 9.64%
- Average trip distance: approximately 3.50 miles
- Average trip duration: approximately 17.28 minutes
- Average fare: approximately $19.97

### Rideshare (2025, 12 files)
- Original records: 243,589,684
- Cleaned records: 243,513,002
- Removed records: 76,682
- Removed: 0.03%
- Average trip distance: approximately 5.03 miles
- Average trip duration: approximately 19.87 minutes
- Average base passenger fare: approximately $26.94

Across both datasets:
- Demand is lowest during early morning hours
- Demand is highest during late afternoon and early evening
- Trip distance and fare amount have a strong positive relationship

See the full analysis in:

```text
phase2_report.md
```

## Reproducibility

Random sampling uses a fixed seed of 42.

The Phase 2 notebook has been tested using Run All without errors.

Before final submission, the complete workflow should also be tested in a fresh environment or on another team member's machine.

## Requirements

Major Python packages include:
- Polars
- Pandas
- PyArrow
- Matplotlib
- Jupyter

Install all dependencies using:

```bash
python -m pip install -r requirements.txt
```
