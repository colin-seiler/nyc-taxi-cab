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

from functools import reduce

scope = load("run_scope").first()
start_month, end_month = scope.start_month, scope.end_month
manifest = load("bronze_manifest")


def build_silver(source):
    """Clean one source ("yellow" or "rideshare") into silver_<source>, with per-rule counts in quality_<source>."""
    bronze = load("bronze_" + source).where(F.col("source_month").between(start_month, end_month))
    is_yellow = source == "yellow"

    # The same field has a different column name in each source.
    pickup_column = "tpep_pickup_datetime" if is_yellow else "pickup_datetime"
    dropoff_column = "tpep_dropoff_datetime" if is_yellow else "dropoff_datetime"
    distance_column = "trip_distance" if is_yellow else "trip_miles"
    fare_column = "fare_amount" if is_yellow else "base_passenger_fare"
    tip_column = "tip_amount" if is_yellow else "tips"

    def optional(name, dtype):
        """The column cast to dtype, or a typed null when this source does not have it."""
        return F.col(name).cast(dtype) if name in bronze.columns else F.lit(None).cast(dtype)

    # Rideshare keeps Uber (HV0003) and Lyft (HV0005). Other licenses get a null service and fail the provider rule.
    service = (
        F.lit("Yellow Taxi") if is_yellow
        else F.when(F.col("hvfhs_license_num") == "HV0003", "Uber").when(F.col("hvfhs_license_num") == "HV0005", "Lyft")
    )

    # One shared schema for both sources
    trips = bronze.select(
        "source_month",
        "source_file",
        service.alias("service"),
        F.col(pickup_column).cast("timestamp_ntz").alias("pickup_ts"),
        F.col(dropoff_column).cast("timestamp_ntz").alias("dropoff_ts"),
        F.col(distance_column).cast("double").alias("distance_miles"),
        F.col(fare_column).cast("double").alias("base_fare"),
        optional(tip_column, "double").alias("tip"),
        optional("total_amount", "double").alias("taxi_total"),
        optional("pulocationid", "long").alias("pickup_zone"),
        optional("dolocationid", "long").alias("dropoff_zone"),
        optional("passenger_count", "long").alias("passenger_count"),
    )
    trips = trips.withColumn("duration_min", (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0)

    # Phase 2 cleaning rules
    rules = {
        "provider": F.col("service").isNotNull(),
        "month": F.date_format("pickup_ts", "yyyy-MM") == F.col("source_month"),
        "time_order": F.col("dropoff_ts") > F.col("pickup_ts"),
        "distance": F.col("distance_miles").between(0, 120) & (F.col("distance_miles") > 0) & ~F.isnan("distance_miles"),
        "duration": F.col("duration_min").between(1, 360),
        "fare": F.col("base_fare").between(0, 1000) & ~F.isnan("base_fare"),
    }
    if is_yellow:
        rules["total"] = F.col("taxi_total").between(0, 1000) & ~F.isnan("taxi_total")
    # A missing value counts as a failed rule.
    rules = {name: F.coalesce(rule, F.lit(False)) for name, rule in rules.items()}
    passes_all_rules = reduce(lambda a, b: a & b, rules.values())

    # One row per month: raw, clean and removed counts, plus a failure count per rule.
    # One trip can fail several rules, so the failure counts do not add up to removed_rows.
    quality = (
        trips.groupBy("source_month")
        .agg(
            F.count("*").alias("raw_rows"),
            F.sum(passes_all_rules.cast("long")).alias("clean_rows"),
            *[F.sum((~rule).cast("long")).alias("failed_" + name) for name, rule in rules.items()],
        )
        .withColumn("source", F.lit(source))
        .withColumn("removed_rows", F.col("raw_rows") - F.col("clean_rows"))
    )
    save(quality, "quality_" + source)

    silver = (
        trips.where(passes_all_rules)
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("pickup_weekday", ((F.dayofweek("pickup_ts") + 5) % 7 + 1).cast("int"))  # Monday=1 Sunday=7
    )
    save(silver, "silver_" + source)

    # Validate against the unfiltered Bronze manifest and actual Silver row count.
    silver_counts = (
        load("silver_" + source)
        .groupBy("source_month").count()
        .withColumnRenamed("count", "actual_clean")
    )
    manifest_counts = (
        manifest.where(F.col("source") == source)
        .select("source_month", F.col("raw_rows").alias("manifest_raw"))
    )
    check = (
        load("quality_" + source)
        .join(manifest_counts, "source_month", "full")
        .join(silver_counts, "source_month", "left")
    )
    mismatches = check.where(
        F.col("manifest_raw").isNull()
        | F.col("raw_rows").isNull()
        | (F.col("raw_rows") != F.col("manifest_raw"))                              
        | (F.col("clean_rows") != F.coalesce(F.col("actual_clean"), F.lit(0)))
    )
    assert mismatches.count() == 0, "Row count mismatch"
    display(check.orderBy("source_month"))


build_silver("yellow")
build_silver("rideshare")
