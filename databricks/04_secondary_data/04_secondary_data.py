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

from pathlib import Path

# Run download_inputs.py --reference-only locally if outbound access is restricted; upload both CSVs.
for filename in ["taxi_zone_lookup.csv", "nyc_weather_daily.csv"]:
    assert Path(volume, filename).exists(), f"Upload {filename} to {volume}; see download_inputs.py --reference-only"

zones = spark.read.option("header", True).csv(volume + "/taxi_zone_lookup.csv").select(
    F.col("LocationID").cast("long").alias("zone_id"),
    F.col("Borough").alias("borough"),
    F.col("Zone").alias("zone_name"),
)
weather = spark.read.option("header", True).csv(volume + "/nyc_weather_daily.csv").select(
    F.to_date("date").alias("weather_date"),
    F.col("temperature_mean_c").cast("double"),
    F.col("precipitation_mm").cast("double"),
)

# Exactly one row per zone and per date, and no missing or negative weather values.
assert zones.groupBy("zone_id").count().where("count != 1 OR zone_id IS NULL").count() == 0
assert weather.groupBy("weather_date").count().where("count != 1 OR weather_date IS NULL").count() == 0
assert weather.where("temperature_mean_c IS NULL OR precipitation_mm IS NULL OR precipitation_mm < 0").count() == 0
save(zones, "ref_zones")
save(weather, "ref_weather")

# Same-day weather
gold_zone_weather = (
    load("gold_zone_daily")
    .join(zones, F.col("pickup_zone") == F.col("zone_id"), "left").drop("zone_id")
    .join(weather, F.col("pickup_date") == F.col("weather_date"), "left").drop("weather_date")
    .withColumn(
        "weather_group",
        F.when(F.col("precipitation_mm").isNull(), "Unknown")
        .when(F.col("precipitation_mm") >= 1, "Wet (>=1 mm)")
        .otherwise("Dry (<1 mm)"),
    )
)
save(gold_zone_weather, "gold_zone_weather")

# Previous-day weather
gold_model_weather = (
    load("gold_model_sample")
    .join(weather, F.date_sub(F.col("pickup_date"), 1) == F.col("weather_date"), "left").drop("weather_date")
    .withColumnRenamed("temperature_mean_c", "prev_temperature_c")
    .withColumnRenamed("precipitation_mm", "prev_precipitation_mm")
)
save(gold_model_weather, "gold_model_weather")

# Every row must have weather. A gap means the weather file does not cover the full range plus the day before.
for table_name, weather_column in [("gold_zone_weather", "precipitation_mm"), ("gold_model_weather", "prev_precipitation_mm")]:
    coverage = load(table_name).agg(
        F.count("*").alias("rows"),
        F.sum(F.col(weather_column).isNull().cast("long")).alias("missing_weather"),
    ).first()
    print(table_name, coverage)
    assert coverage.rows > 0 and coverage.missing_weather == 0, \
        "Weather coverage incomplete; download full active range including previous day"
