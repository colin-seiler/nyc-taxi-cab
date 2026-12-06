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

# Full-data summaries
# Only aggregate results are collected, never the full trip table.

trips = load("silver_yellow").unionByName(load("silver_rideshare"))

gold_monthly = trips.groupBy("service", "source_month").agg(
    F.count("*").alias("trips"),
    F.avg("base_fare").alias("mean_base_fare"),
    F.avg("distance_miles").alias("mean_distance"),
    F.avg("tip").alias("mean_recorded_tip"),
    F.corr("distance_miles", "base_fare").alias("distance_fare_r"),
    (F.sum("base_fare") / F.sum("distance_miles")).alias("fare_per_mile"),  # total fare / total miles
)
save(gold_monthly, "gold_monthly")

gold_hourly = trips.groupBy("service", "pickup_weekday", "pickup_hour").agg(
    F.count("*").alias("trips"),
    F.avg("base_fare").alias("mean_base_fare"),
)
save(gold_hourly, "gold_hourly")

# Pickup-zone totals include all observed zone IDs. Completed trips proxy usage, not wait time/availability.
gold_zone_daily = trips.groupBy("pickup_date", "pickup_zone", "service").agg(
    F.count("*").alias("trips"),
    F.avg("base_fare").alias("mean_base_fare"),
)
save(gold_zone_daily, "gold_zone_daily")

# Fare comparison: same OD, month, hour and half-mile distance band; minimum 30 observations per cell applied in stage 07.
# Zones 264 and 265 are "Unknown" and "Outside of NYC", so routes keep zones 1 to 263 only.
route_trips = (
    trips.where(F.col("pickup_zone").between(1, 263) & F.col("dropoff_zone").between(1, 263))
    .withColumn("distance_band", F.floor(F.col("distance_miles") * 2) / 2)  # 0.0, 0.5, 1.0, ...
)
gold_route_fares = (
    route_trips
    .groupBy("source_month", "pickup_zone", "dropoff_zone", "pickup_hour", "distance_band", "service")
    .agg(
        F.count("*").alias("trips"),
        F.avg("base_fare").alias("mean_base_fare"),
    )
)
save(gold_route_fares, "gold_route_fares")

# COMMAND ----------

# Bounded model sample
# Service-stratified: Spark scans the full input, but at most `sample_per_service` rows per service go to the driver.

sample_per_service = int(widget("sample_per_service", "30000"))
assert 1000 <= sample_per_service <= 100000

eligible_rows = {row.service: row["count"] for row in route_trips.groupBy("service").count().collect()}
MODEL_COLUMNS = [
    "service", "pickup_date", "pickup_hour", "pickup_weekday",
    "pickup_zone", "dropoff_zone", "distance_miles", "base_fare",
]

service_samples = []
for service in ["Yellow Taxi", "Uber", "Lyft"]:
    n_eligible = eligible_rows.get(service, 0)
    assert n_eligible > 0, f"No eligible rows for {service}"
    # Give every row a seeded random number, keep roughly 1.5x the cap, then take the cap with the lowest numbers.
    keep_fraction = min(1.0, sample_per_service * 1.5 / n_eligible)
    service_sample = (
        route_trips.where(F.col("service") == service)
        .select(*MODEL_COLUMNS)
        .withColumn("_r", F.rand(42))
        .where(F.col("_r") < keep_fraction)
        .orderBy("_r")
        .limit(sample_per_service)
        .drop("_r")
    )
    service_samples.append(service_sample)

model_sample = service_samples[0].unionByName(service_samples[1]).unionByName(service_samples[2])
save(model_sample, "gold_model_sample")
display(load("gold_model_sample").groupBy("service").count())
display(load("gold_monthly").orderBy("source_month", "service"))
