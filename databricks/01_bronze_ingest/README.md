# 01 Bronze ingest

## What this stage does and why
Load original TLC Yellow Taxi and HVFHV Parquet files into Unity Catalog. Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. Keep the original files in `raw_tlc` and preserve the original schema in `bronze_manifest`. The original Parquet files are authoritative; casting can change physical types.

This is a very important step, no matter what we do to our data we are left with the original data to revert to or try running again. If there is an error or bad process we do not have to worry about losing our data. This also makes our pipeline processes repeatable, we can always rerun them when needed or update the information

## Inputs
TLC Yellow Taxi and HVFHV monthly Parquet files, downloaded into the `raw_tlc` volume by the notebook or uploaded from `download_inputs.py`.

## How it works
Bronze Delta tables retain all fields with case-normalized names, compatible numeric types and local timestamps. No filtering is applied. A completed monthly Delta partition is replaced on reruns, not appended. `run_scope` and `bronze_manifest` are published only once all requested files succeed.

## What we tried
Direct cloud download vs upload is an implementation alternative, not an observed result yet.

We download all files directly to our catalog using `01_bronze_ingest`. Our process reads our input months, downloads any missing files from our range, and places the files in a newly mad `raw_tlc` volume if it is missing.

## What worked and what didn't
In some scenarios we had trouble downloading our data in the pipeline, ususally with some 400 error. We built a file outside of our pipeline process that will download the files on a local computer allowing you to upload any files as needed.

## Outputs (tables, counts)
`bronze_yellow`, `bronze_rideshare`, `bronze_manifest`, `run_scope`, original files.

This is generally the longest part of our process, the third section of our file took 34 minutes to process all of our 1.8 billion rows the first time it ran on all of our months from `02-2019`-`12-2025`.

## How to reproduce (run order, widgets, dependencies)
Import `01_bronze_ingest.py` as a Databricks source notebook, attach serverless compute, select your writable catalog and schema. First run with 2025-01 through 2025-03 (technical test only); for final historical results choose 2019-02 through 2025-12. Keep the same catalog/schema for stages 02–08. `download_if_missing=yes` attempts direct downloads to the volume. If there are issues downloading from the site, use `download_inputs.py` on your PC and upload the files to the created `raw_tlc` volume, then set `no`. Do not upload trip files to GitHub. Do not start downstream stages until the notebook succeeds. Check two manifest entries per month and row counts. If unexpected schema evolution causes an error, inspect the original schema and document the correction rather than silently skipping months.

Instead of running in notebooks, you can also run our pipeline located directly in the Jobs and Pipeline tab. This is probably the easiest way to run it and view every step.