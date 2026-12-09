# 01 Bronze ingest

## What this stage does and why
Load original TLC Yellow Taxi and HVFHV Parquet files into Unity Catalog. Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page . Keep the original files in `raw_tlc` and preserve the original schema in `bronze_manifest`. The original Parquet files are authoritative; casting can change physical types.

To fill: why a raw, unfiltered layer is needed before cleaning.

## Inputs
TLC Yellow Taxi and HVFHV monthly Parquet files, downloaded into the `raw_tlc` volume by the notebook or uploaded from `download_inputs.py`.

## How it works
Bronze Delta tables retain all fields with case-normalized names, compatible numeric types and local timestamps. No filtering is applied. A completed monthly Delta partition is replaced on reruns, not appended. `run_scope` and `bronze_manifest` are published only once all requested files succeed.

## What we tried
Direct cloud download vs upload is an implementation alternative, not an observed result yet.

To fill: which download route was used.

## What worked and what didn't
To fill: failed download or schema issues and how they were resolved.

## Outputs (tables, counts)
`bronze_yellow`, `bronze_rideshare`, `bronze_manifest`, `run_scope`, original files.

To fill: scope, runtime, observed counts.

## How to reproduce (run order, widgets, dependencies)
Import `01_bronze_ingest.py` as a Databricks source notebook, attach serverless compute, select your writable catalog and schema. First run with 2025-01 through 2025-03 (technical test only); for final historical results choose 2019-02 through 2025-12. Keep the same catalog/schema for stages 02–08. `download_if_missing=yes` attempts direct downloads to the volume. Free Edition network restrictions may block this; if so use `download_inputs.py` on your PC and upload the files to the created `raw_tlc` volume, then set `no`. Do not upload trip files to GitHub. Do not start downstream stages until the notebook succeeds. Check two manifest entries per month and row counts. If unexpected schema evolution causes an error, inspect the original schema and document the correction rather than silently skipping months.
