# Databricks notebook source
from pyspark.sql import functions as F, types as T, Window
import re

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v) for v in (catalog, schema)), "Use simple catalog/schema names"
ns = f"`{catalog}`.`{schema}`"
volume = f"/Volumes/{catalog}/{schema}/raw_tlc"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}")
# TLC timestamps are local wall-clock times; interpret them consistently without UTC conversion.
spark.conf.set("spark.sql.session.timeZone", "UTC")
def table(name): return f"{ns}.`{name}`"
def load(name): return spark.table(table(name))
def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

# Final story notebook: display tables and native Databricks visualizations.
# COMMAND ----------
# MAGIC %md
# MAGIC # NYC Taxi vs Rideshare — Phase 3 results
# MAGIC Read the evidence in order. Create native visualizations on each result using the suggested axes.
# MAGIC Base fares are not total bills. Completed pickups are not availability or wait-time measurements.
# COMMAND ----------
from functools import reduce
quality=load('quality_yellow').select('source','raw_rows','clean_rows','removed_rows').unionByName(load('quality_rideshare').select('source','raw_rows','clean_rows','removed_rows'))
display(quality.groupBy('source').sum('raw_rows','clean_rows','removed_rows'))
# COMMAND ----------
display(load('gold_monthly').orderBy('source_month','service')) # line: month vs trips / mean_base_fare by service
# COMMAND ----------
display(load('uc_fare_monthly').orderBy('source_month')) # line: matched cohort differences in USD
# COMMAND ----------
display(load('model_metrics').where("split='test' AND service='ALL'").orderBy('mae')) # bar: model vs MAE
# COMMAND ----------
display(load('model_selection'))
display(load('model_scenarios').orderBy('scenario_id','service')) # grouped bar: scenario vs predicted_base_fare
# COMMAND ----------
display(load('uc_airport_weather').orderBy('zone_name','weekday','weather_group','service')) # grouped bar: service vs mean_daily_trips, filter zone/weekday
# COMMAND ----------
display(load('ai_prompt_metrics'))
display(load('ai_selected_review').select('zone_name','pickup_date','trips','baseline','change_pct','ai_text'))
# COMMAND ----------
# MAGIC %md
# MAGIC ## Final interpretation (complete after running)
# MAGIC - State the actual scope and cleaning counts from the outputs above.
# MAGIC - Use case A: give matched-fare differences, validation-selected model and held-out test errors.
# MAGIC - Use case B: give actual airport/zone service shares, wet/dry comparison and caveats.
# MAGIC - Explain whether prior-day weather improved model performance, and how AI output was checked.
# MAGIC - Include unsuccessful attempts, runtime limitations, and one practical recommendation per use case.
