# NYC Yellow Taxi vs Rideshare — EAS 587 Phase 3 implementation kit

This is an **unexecuted implementation draft**, not a completed submission. It follows the eight required Databricks stages. Copy the `databricks/` folder and `download_inputs.py` into the existing Phase 2 repository without replacing the old files. Team: Hwimyeong Baek and Colin Seiler. The existing Phase 2 report covers February 2019–December 2025, and the repository defaults to 2025 for reproducibility; this kit supports that entire historical range. Start with three months only as a smoke test; the final run must match the agreed project scope and disclose any limits. Do not report smoke-test results as full historical results.

## Quick start
1. Open Databricks and select a writable Unity Catalog catalog (the notebook defaults to current catalog). Create/import a Git folder or import the source notebooks manually. The `.py` files start with `# Databricks notebook source`. In a Git folder they are recognized as notebooks. Keep all eight folders and READMEs in GitHub.
2. Open `databricks/01_bronze_ingest/01_bronze_ingest.py` and attach serverless compute. Run the first cell, check the catalog and schema widgets, then run the rest. Default `start_month=2025-01`, `end_month=2025-03`. The notebook creates schema `taxi_phase3` and volume `raw_tlc` if permitted.
3. If download fails (Free Edition restricts outbound access), use Windows Git Bash on your PC: `py -m pip install requests` and `py download_inputs.py --start 2025-01 --end 2025-03`. Upload the Parquet and two CSV files via Catalog → selected catalog → taxi_phase3 → raw_tlc → Upload. Set `download_if_missing=no` and rerun Bronze. If the notebook downloads trip files successfully, you only need `py download_inputs.py --reference-only` and upload the two CSVs for stage 04. Keep the weather metadata JSON with your source documentation. For full history, set start/end to 2019-02/2025-12 and use batches if local storage/network/compute quotas require. If ingesting in batches, keep a record of completed months and rerun stage 01 for the full scope with files already present to publish the complete manifest. Raw data is never pushed to GitHub.
4. Run stages 02–08 in order using the same catalog and schema. Stages 02 onward overwrite the derived Delta tables for the active scope; do not mix two team members' runs in the same schema at once. Stage 05 requires scikit-learn, numpy, pandas and joblib; install missing packages in the notebook environment. Stage 06 requires an available `ai_query` endpoint. Run all stages after changing scope.
5. After testing, run the actual agreed full scope and capture real row counts, model metrics, prompts/results, visualizations, runtimes and limitations. Update every README with observed evidence, including failures. Do not claim any success before running. If Free Edition quotas make full history impossible, discuss options with instructor and clearly disclose the actual scope rather than claiming completeness.
6. Share the private GitHub repository and Databricks workspace with instructor/TA; keep access through grading. Final presentation week of Dec 7; deliverables due Dec 11, 2026 at 11:59 PM (assignment).

## Run order and artifacts
| Stage | Main artifact | Purpose |
|---|---|---|
| 01_bronze_ingest | bronze_yellow, bronze_rideshare, bronze_manifest | original Parquet + Delta |
| 02_silver_clean | silver_yellow, silver_rideshare, quality tables | same Phase 2 cleaning rules |
| 03_gold_build | gold_monthly, gold_hourly, gold_zone_daily, gold_route_fares, gold_model_sample | full-data aggregates and bounded sample |
| 04_secondary_data | ref_weather, ref_zones, gold_zone_weather, gold_model_weather | weather and zone enrichment |
| 05_modeling | model_metrics, model_selection, model_scenarios | baseline, Ridge, Random Forest and weather ablation |
| 06_ai_query | ai_prompt_metrics, ai_selected_review | evidence-constrained anomaly explanations |
| 07_use_cases | uc_matched_fares, uc_fare_monthly, uc_airport_weather | fare comparison and airport/hotspot use |
| 08_dashboard_results_story | story notebook outputs | native Databricks charts and final narrative |

## Sources and design decisions
- Existing project: https://github.com/colin-seiler/nyc-taxi-cab (Phase 2 code and report; actual full-history counts must be computed again).
- Primary TLC trip records and zone lookup: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Secondary data: https://open-meteo.com/en/docs/historical-weather-api (daily Central Park-area reanalysis, prior-day variables for modeling).
- AI function: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query
- Free Edition limits: https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

No model scores, AI output, weather effect, or Databricks runtime were observed while creating this kit. Review the notebooks and fill actual evidence in each stage. The implementation uses Spark for data engineering and bounded scikit-learn training inside Databricks. No credentials or cloud configuration are included.
