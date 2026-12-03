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

# Use case A: compare base fare on matched route/time/distance cohorts.
routes=load('gold_route_fares').where('trips >= 30')
key=['source_month','pickup_zone','dropoff_zone','pickup_hour','distance_band']
# Inner join ensures the displayed cohorts have enough records for all three services.
wide=routes.where("service = 'Yellow Taxi'").select(*key,F.col('mean_base_fare').alias('taxi_fare'),F.col('trips').alias('taxi_n'))
for svc,prefix in [('Uber','uber'),('Lyft','lyft')]:
    wide=wide.join(routes.where(F.col('service')==svc).select(*key,F.col('mean_base_fare').alias(prefix+'_fare'),F.col('trips').alias(prefix+'_n')),key,'inner')
wide=wide.withColumn('uber_minus_taxi',F.col('uber_fare')-F.col('taxi_fare')).withColumn('lyft_minus_taxi',F.col('lyft_fare')-F.col('taxi_fare'))
save(wide,'uc_matched_fares')
assert load('uc_matched_fares').limit(1).count()>0,'No matched cohorts; consider broader time/distance bins and document change'
save(load('uc_matched_fares').groupBy('source_month').agg(F.count('*').alias('matched_cohorts'),F.avg('uber_minus_taxi').alias('mean_cohort_uber_minus_taxi'),F.avg('lyft_minus_taxi').alias('mean_cohort_lyft_minus_taxi')),'uc_fare_monthly')
# Use case B: observed pickup mix by airport / Penn-MSG and wet/dry days.
# Fill missing service counts with zero only when a zone-day has at least one observed pickup.
z=load('gold_zone_weather').where(F.col('pickup_zone').isin(1,132,138,186))
meta=z.select('pickup_zone','pickup_date','zone_name','weather_group').distinct()
services=spark.createDataFrame([('Yellow Taxi',),('Uber',),('Lyft',)],'service string')
full=meta.crossJoin(services).join(z.select('pickup_zone','pickup_date','service','trips'),['pickup_zone','pickup_date','service'],'left').fillna(0,subset=['trips'])
full=full.withColumn('weekday',F.dayofweek('pickup_date'))
# Compare by weekday and weather category; report day counts to expose sparse cells.
air=full.groupBy('pickup_zone','zone_name','weekday','weather_group','service').agg(F.count('*').alias('observed_days'),F.avg('trips').alias('mean_daily_trips'),F.sum('trips').alias('total_trips'))
air=air.withColumn('pickup_share',F.col('total_trips')/F.sum('total_trips').over(Window.partitionBy('pickup_zone','weekday','weather_group')))
save(air,'uc_airport_weather')
display(load('uc_fare_monthly').orderBy('source_month')); display(load('model_selection')); display(load('model_scenarios')); display(load('uc_airport_weather').orderBy('pickup_zone','weekday','weather_group','service')); display(load('ai_selected_review').select('zone_name','pickup_date','change_pct','ai_text'))
