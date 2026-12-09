# Databricks notebook source
# Setup
import re

from pyspark.sql import functions as F

import os
import sys
sys.path.append(os.path.abspath(".."))  # msg_config.py sits in databricks/
from msg_config import EXCLUDED_REFERENCE_DAYS, FIRST_DAY, LAST_DAY, N_DAYS, N_MONTHS, N_TEST_DAYS, REFERENCE_YEAR, ZONE

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"
spark.conf.set("spark.sql.session.timeZone", "UTC")

def table(name):
    return f"{namespace}.`{name}`"

def load(name):
    return spark.table(table(name))

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

# 4.1 Dependency check

months = spark.sql(f"""
    SELECT 'yellow' AS source, count(DISTINCT source_month) AS months, min(source_month) AS first, max(source_month) AS last
    FROM {table('silver_yellow')}
    UNION ALL
    SELECT 'rideshare', count(DISTINCT source_month), min(source_month), max(source_month)
    FROM {table('silver_rideshare')}
""").collect()
for row in months:
    print(row)
    expected = (N_MONTHS, FIRST_DAY.strftime("%Y-%m"), LAST_DAY.strftime("%Y-%m"))
    assert (row.months, row.first, row.last) == expected, f"{row.source} does not cover {FIRST_DAY} to {LAST_DAY}"

# COMMAND ----------

# 4.2 gold_msg_hourly

HOURLY_SQL = """
    WITH pickups AS (
        SELECT pickup_date, pickup_hour FROM {yellow} WHERE pickup_zone = {zone}
        UNION ALL
        SELECT pickup_date, pickup_hour FROM {rideshare} WHERE pickup_zone = {zone}
    ),
    by_hour AS (
        SELECT IF(pickup_hour < 6, date_sub(pickup_date, 1), pickup_date) AS service_date,
               pickup_hour AS hour,
               count(*) AS trips
        FROM pickups
        GROUP BY 1, 2
    ),
    spine AS (
        SELECT service_date, hour
        FROM (SELECT explode(sequence(DATE'{first}', DATE'{last}')) AS service_date)
        CROSS JOIN (SELECT explode(sequence(0, 23)) AS hour)
    )
    SELECT s.service_date,
           s.hour,
           (s.hour + 18) % 24 AS hour_order,
           coalesce(b.trips, 0) AS trips
    FROM spine s
    LEFT JOIN by_hour b USING (service_date, hour)
"""

hourly = spark.sql(HOURLY_SQL.format(
    yellow=table("silver_yellow"), rideshare=table("silver_rideshare"), zone=ZONE, first=FIRST_DAY, last=LAST_DAY,
))
save(hourly, "gold_msg_hourly")

# COMMAND ----------

# 4.3 gold_msg_days

DAYS_SQL = """
    WITH days AS (
        SELECT service_date,
               sum(trips) AS daily_trips,
               transform(array_sort(collect_list(struct(hour_order, trips))), x -> x.trips) AS hourly_trips
        FROM {hourly}
        GROUP BY service_date
    ),
    events AS (
        SELECT event_date,
               array_sort(collect_list(event_type)) AS events_held,
               collect_list(IF(no_fans, NULL, event_type)) AS with_fans,
               bool_or(no_fans) AS no_fans
        FROM {events}
        GROUP BY event_date
    )
    SELECT d.service_date,
           date_format(d.service_date, 'EEEE') AS weekday,
           d.daily_trips,
           d.hourly_trips,
           transform(d.hourly_trips, t -> t / d.daily_trips) AS hourly_shares,
           coalesce(e.events_held, array()) AS events_held,
           IF(size(coalesce(e.with_fans, array())) = 0, array('NONE'), array_sort(array_distinct(e.with_fans))) AS true_events,
           CASE size(coalesce(e.with_fans, array()))
               WHEN 0 THEN 'NONE'
               WHEN 1 THEN 'EVENT'
               ELSE 'TWO_EVENTS'
           END AS true_coarse,
           coalesce(e.no_fans, false) AS no_fans,
           IF(year(d.service_date) = {reference_year}, 'reference', 'test') AS period,
           year(d.service_date) = {reference_year} AND d.service_date IN ({excluded}) AS excluded_day
    FROM days d
    LEFT JOIN events e ON e.event_date = d.service_date
"""

days = spark.sql(DAYS_SQL.format(
    hourly=table("gold_msg_hourly"),
    events=table("silver_msg_events"),
    excluded=", ".join(f"DATE'{day}'" for day in EXCLUDED_REFERENCE_DAYS),
    reference_year=REFERENCE_YEAR,
))
save(days, "gold_msg_days")
gold = load("gold_msg_days")

# COMMAND ----------

# 4.4 Checks

assert gold.count() == N_DAYS, gold.count()
assert gold.where("period = 'test'").count() == N_TEST_DAYS
assert gold.where("size(hourly_trips) <> 24").count() == 0
assert gold.where("excluded_day").count() == len(EXCLUDED_REFERENCE_DAYS)

expected_trips = spark.sql(f"""
    SELECT count(*) AS n FROM (
        SELECT pickup_date, pickup_hour FROM {table('silver_yellow')} WHERE pickup_zone = {ZONE}
        UNION ALL
        SELECT pickup_date, pickup_hour FROM {table('silver_rideshare')} WHERE pickup_zone = {ZONE}
    )
    WHERE NOT (pickup_date = DATE'{FIRST_DAY}' AND pickup_hour < 6)
""").first().n
assert load("gold_msg_hourly").agg(F.sum("trips")).first()[0] == expected_trips, "Hourly trips don't add up to Silver"

display(gold.groupBy("period", "true_coarse").count().orderBy("period", "true_coarse"))
display(gold.select(F.min("daily_trips"), F.max("daily_trips"), F.sum((F.col("daily_trips") == 0).cast("int")).alias("zero_trip_days")))
display(gold.where("no_fans").select("service_date", "events_held", "true_events", "true_coarse").orderBy("service_date"))
