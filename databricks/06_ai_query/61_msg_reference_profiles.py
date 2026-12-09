# Databricks notebook source
# Setup
import re

from pyspark.sql import functions as F

import os
import sys
sys.path.append(os.path.abspath(".."))  # msg_config.py sits in databricks/
from msg_config import EXCLUDED_REFERENCE_DAYS

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"

def table(name):
    return f"{namespace}.`{name}`"

def load(name):
    return spark.table(table(name))

def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

# 5.1 and 5.2 No-event days
PROFILES_SQL = """
    WITH no_event_days AS (
        SELECT weekday, hourly_shares
        FROM {days}
        WHERE period = 'reference' AND NOT excluded_day AND size(events_held) = 0
    ),
    by_hour AS (
        SELECT weekday, pos, percentile(share, 0.5) AS median_share, count(*) AS n_days
        FROM no_event_days LATERAL VIEW posexplode(hourly_shares) hours AS pos, share
        GROUP BY weekday, pos
    ),
    rescaled AS (
        SELECT *, median_share / sum(median_share) OVER (PARTITION BY weekday) AS profile_share
        FROM by_hour
    )
    SELECT weekday,
           max(n_days) AS n_days,
           transform(array_sort(collect_list(struct(pos, profile_share))), x -> x.profile_share) AS profile_shares
    FROM rescaled
    GROUP BY weekday
"""

assert load("gold_msg_days").where("excluded_day").count() == len(EXCLUDED_REFERENCE_DAYS)

# COMMAND ----------

# 5.3 Weekday profiles
save(spark.sql(PROFILES_SQL.format(days=table("gold_msg_days"))), "gold_msg_profiles")
profiles = load("gold_msg_profiles")

assert profiles.count() == 7
assert profiles.where("size(profile_shares) <> 24").count() == 0
assert profiles.where("abs(aggregate(profile_shares, 0D, (a, x) -> a + x) - 1) > 1e-9").count() == 0
display(profiles.select("weekday", "n_days").orderBy("weekday"))

# COMMAND ----------

# 5.5 Coarse baseline
BASELINE_SQL = """
    WITH reference AS (
        SELECT true_coarse, count(*) AS days_reference
        FROM {days}
        WHERE period = 'reference' AND NOT excluded_day
        GROUP BY true_coarse
    ),
    test AS (
        SELECT true_coarse, count(*) / sum(count(*)) OVER () AS share_of_test_days
        FROM {days}
        WHERE period = 'test'
        GROUP BY true_coarse
    )
    SELECT r.true_coarse AS label, r.days_reference, t.share_of_test_days AS test_accuracy_if_always_guessed
    FROM reference r
    LEFT JOIN test t USING (true_coarse)
    ORDER BY r.days_reference DESC
"""

baseline = spark.sql(BASELINE_SQL.format(days=table("gold_msg_days")))
save(baseline.limit(1), "gold_msg_baseline")
display(baseline)
display(load("gold_msg_baseline"))
