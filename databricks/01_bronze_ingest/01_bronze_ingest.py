# Databricks notebook source
from pyspark.sql import functions as F, types as T, Window
import re


def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()


catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"
volume = f"/Volumes/{catalog}/{schema}/raw_tlc"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")

# TLC timestamps are local wall-clock times. A UTC session time zone stops Spark from shifting them.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def table(name):
    return f"{namespace}.`{name}`"


def load(name):
    return spark.table(table(name))


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

from datetime import date
from pathlib import Path
import requests

start_month = widget("start_month", "2019-02")
end_month = widget("end_month", "2025-12")
download_if_missing = widget("download_if_missing", "yes").lower() == "yes"
assert re.fullmatch(r"\d{4}-\d{2}", start_month) and re.fullmatch(r"\d{4}-\d{2}", end_month)

# Expand the range into a list of months, e.g. ["2025-01", "2025-02", "2025-03"].
current_month = date.fromisoformat(start_month + "-01")
last_month = date.fromisoformat(end_month + "-01")
assert date(2019, 2, 1) <= current_month <= last_month <= date(2025, 12, 1), \
    "Phase 2 historical scope is Feb 2019–Dec 2025"
months = []
while current_month <= last_month:
    months.append(current_month.strftime("%Y-%m"))
    current_month = date(current_month.year + (current_month.month == 12), current_month.month % 12 + 1, 1)

spark.sql(f"CREATE VOLUME IF NOT EXISTS {namespace}.raw_tlc")
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/"


def ensure_file(filename):
    """Return the volume path of a TLC file, downloading it first if it is missing."""
    path = Path(volume) / filename
    if path.exists() and path.stat().st_size > 8:
        return str(path)
    if not download_if_missing:
        raise FileNotFoundError(f"Upload {filename} to {volume}")

    tmp = path.with_suffix(".part")
    try:
        with requests.get(TLC_BASE_URL + filename, stream=True, timeout=(20, 180)) as response:
            response.raise_for_status()
            with tmp.open("wb") as f:
                for block in response.iter_content(2**20):
                    f.write(block)
        # Check both Parquet magic bytes before publishing the file.
        with tmp.open("rb") as f:
            assert f.read(4) == b"PAR1"
            f.seek(-4, 2)
            assert f.read(4) == b"PAR1"
        tmp.rename(path)
    except Exception as exc:
        if tmp.exists():
            tmp.unlink()
        raise RuntimeError(f"Download failed: {filename}. Use local download_inputs.py and upload to {volume}.") from exc
    return str(path)

# COMMAND ----------
# Keep immutable original Parquet files in the volume. Normalize only names and physical types in Bronze.
# All original columns are retained; new optional columns can appear in later months.
import json

SOURCES = [("yellow", "yellow_tripdata"), ("rideshare", "fhvhv_tripdata")]

ID_COLUMNS = {"vendorid", "pulocationid", "dolocationid", "ratecodeid", "passenger_count", "payment_type"}
MANIFEST_SCHEMA = (
    "source string, source_month string, source_file string, "
    "raw_rows long, bytes long, original_schema string"
)

manifest = []
for source, file_prefix in SOURCES:
    bronze_table = "bronze_" + source
    for month in months:
        filename = f"{file_prefix}_{month}.parquet"
        path = ensure_file(filename)
        raw = spark.read.parquet(path)

        # Column names are lowercased, so two names that differ only by case would collide.
        lower_names = [field.name.lower() for field in raw.schema.fields]
        assert len(set(lower_names)) == len(lower_names), f"Case collision: {filename}"

        columns = []
        for field in raw.schema.fields:
            name = field.name.lower()
            column = F.col(f"`{field.name}`")
            # Some months store an all-empty column with no type (e.g. wav_match_flag in Feb 2019), so the name decides.
            if name.endswith("_flag"):
                column = column.cast("string")
            elif isinstance(field.dataType, (T.TimestampType, T.TimestampNTZType, T.DateType)) or name.endswith("_datetime"):
                column = column.cast("timestamp_ntz")
            elif isinstance(field.dataType, (T.NumericType, T.NullType)):
                column = column.cast("long" if name in ID_COLUMNS else "double")
            else:
                column = column.cast("string")
            columns.append(column.alias(name))

        bronze = (
            raw.select(*columns)
            .withColumn("source_month", F.lit(month))
            .withColumn("source_file", F.lit(filename))
        )

        # The first write creates the table. Later writes replace only this month and may add new columns.
        writer = bronze.write.format("delta").mode("overwrite")
        if spark.catalog.tableExists(table(bronze_table)):
            writer = writer.option("replaceWhere", f"source_month = '{month}'").option("mergeSchema", "true")
        writer.saveAsTable(table(bronze_table))

        row_count = load(bronze_table).where(F.col("source_month") == month).count()
        manifest.append((source, month, filename, row_count, Path(path).stat().st_size, json.dumps(raw.dtypes)))
        print(source, month, row_count)

# Only publish the active scope after every requested source/month succeeds.
save(spark.createDataFrame(manifest, MANIFEST_SCHEMA), "bronze_manifest")
save(spark.createDataFrame([(start_month, end_month)], "start_month string, end_month string"), "run_scope")
display(load("bronze_manifest").drop("original_schema").orderBy("source", "source_month"))
