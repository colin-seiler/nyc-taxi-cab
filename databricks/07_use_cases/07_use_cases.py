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

# Use case A: compare base fare on matched route/time/distance cohorts

# A cohort is one month, pickup zone, dropoff borough, pickup hour and half-mile distance band.
COHORT_KEY = ["source_month", "pickup_zone", "dropoff_borough", "pickup_hour", "distance_band"]
dropoff_boroughs = load("ref_zones").select(
    F.col("zone_id").alias("dropoff_zone"),
    F.col("borough").alias("dropoff_borough"),
)
# Pool zone cells into borough cohorts. Weighting by trips gives the exact mean fare of the pooled trips.
routes = (
    load("gold_route_fares")
    .join(dropoff_boroughs, "dropoff_zone", "inner")
    .groupBy(*COHORT_KEY, "service")
    .agg(
        F.sum("trips").alias("trips"),
        (F.sum(F.col("trips") * F.col("mean_base_fare")) / F.sum("trips")).alias("mean_base_fare"),
    )
    .where("trips >= 30")  # each service needs at least 30 trips in a cohort, applied after pooling
)

# Inner joins keep only cohorts where all three services meet the minimum.
matched = routes.where("service = 'Yellow Taxi'").select(
    *COHORT_KEY,
    F.col("mean_base_fare").alias("taxi_fare"),
    F.col("trips").alias("taxi_n"),
)
for service, prefix in [("Uber", "uber"), ("Lyft", "lyft")]:
    service_fares = routes.where(F.col("service") == service).select(
        *COHORT_KEY,
        F.col("mean_base_fare").alias(prefix + "_fare"),
        F.col("trips").alias(prefix + "_n"),
    )
    matched = matched.join(service_fares, COHORT_KEY, "inner")

matched = (
    matched
    .withColumn("uber_minus_taxi", F.col("uber_fare") - F.col("taxi_fare"))
    .withColumn("lyft_minus_taxi", F.col("lyft_fare") - F.col("taxi_fare"))
)
save(matched, "uc_matched_fares")
assert load("uc_matched_fares").limit(1).count() > 0, \
    "No matched cohorts; consider broader time/distance bins and document change"

# Monthly averages. Every matched cohort counts once, whatever its trip count.
fare_monthly = load("uc_matched_fares").groupBy("source_month").agg(
    F.count("*").alias("matched_cohorts"),
    F.avg("uber_minus_taxi").alias("mean_cohort_uber_minus_taxi"),
    F.avg("lyft_minus_taxi").alias("mean_cohort_lyft_minus_taxi"),
)
save(fare_monthly, "uc_fare_monthly")

# COMMAND ----------

# Use case B: observed pickup mix by airport / Penn-MSG and wet/dry days

# Pickup zones to monitor (TLC zone lookup):
# 1 Newark Airport, 132 JFK Airport, 138 LaGuardia Airport, 186 Penn Station/Madison Sq West
HUB_ZONES = [1, 132, 138, 186]
hub_daily = load("gold_zone_weather").where(F.col("pickup_zone").isin(HUB_ZONES))

# Fill missing service counts with zero only when a zone-day has at least one observed pickup.
zone_days = hub_daily.select("pickup_zone", "pickup_date", "zone_name", "weather_group").distinct()
services = spark.createDataFrame([("Yellow Taxi",), ("Uber",), ("Lyft",)], "service string")
daily_by_service = (
    zone_days.crossJoin(services)
    .join(
        hub_daily.select("pickup_zone", "pickup_date", "service", "trips"),
        ["pickup_zone", "pickup_date", "service"],
        "left",
    )
    .fillna(0, subset=["trips"])
    # Monday=1 ... Sunday=7, same as pickup_weekday in stage 02 and Phase 2 (Polars dt.weekday).
    .withColumn("weekday", ((F.dayofweek("pickup_date") + 5) % 7 + 1).cast("int"))
)

# Compare by weekday and weather category; report day counts to expose sparse cells.
airport_weather = (
    daily_by_service
    .groupBy("pickup_zone", "zone_name", "weekday", "weather_group", "service")
    .agg(
        F.count("*").alias("observed_days"),
        F.avg("trips").alias("mean_daily_trips"),
        F.sum("trips").alias("total_trips"),
    )
)
# Each service's share of pickups within the same zone, weekday and weather group.
same_zone_weekday_weather = Window.partitionBy("pickup_zone", "weekday", "weather_group")
airport_weather = airport_weather.withColumn(
    "pickup_share",
    F.col("total_trips") / F.sum("total_trips").over(same_zone_weekday_weather),
)
save(airport_weather, "uc_airport_weather")

# COMMAND ----------

# Show the results next to the model and AI outputs

display(load("uc_fare_monthly").orderBy("source_month"))
display(load("model_selection"))
display(load("model_scenarios"))
display(load("uc_airport_weather").orderBy("pickup_zone", "weekday", "weather_group", "service"))
display(load("ai_selected_review").select("zone_name", "pickup_date", "change_pct", "ai_text"))
