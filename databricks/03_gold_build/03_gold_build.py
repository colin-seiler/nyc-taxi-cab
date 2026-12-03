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

trips=load('silver_yellow').unionByName(load('silver_rideshare'))
# Full-data summaries: only aggregate results are collected, never the full trip table.
save(trips.groupBy('service','source_month').agg(F.count('*').alias('trips'),F.avg('base_fare').alias('mean_base_fare'),F.avg('distance_miles').alias('mean_distance'),F.avg('tip').alias('mean_recorded_tip'),F.corr('distance_miles','base_fare').alias('distance_fare_r'),(F.sum('base_fare')/F.sum('distance_miles')).alias('fare_per_mile')),'gold_monthly')
save(trips.groupBy('service','pickup_weekday','pickup_hour').agg(F.count('*').alias('trips'),F.avg('base_fare').alias('mean_base_fare')),'gold_hourly')
# Pickup-zone totals include all observed zone IDs. Completed trips proxy usage, not wait time/availability.
save(trips.groupBy('pickup_date','pickup_zone','service').agg(F.count('*').alias('trips'),F.avg('base_fare').alias('mean_base_fare')),'gold_zone_daily')
# Fare comparison: same OD, month, hour and half-mile distance band; minimum 30 observations per cell applied in stage 07.
route=trips.where(F.col('pickup_zone').between(1,263)&F.col('dropoff_zone').between(1,263)).withColumn('distance_band',F.floor(F.col('distance_miles')*2)/2)
save(route.groupBy('source_month','pickup_zone','dropoff_zone','pickup_hour','distance_band','service').agg(F.count('*').alias('trips'),F.avg('base_fare').alias('mean_base_fare')),'gold_route_fares')
# Bounded, service-stratified ML sample. Spark scans full input, but only at most 30k rows per service go to driver.
cap=int(widget('sample_per_service','30000')); assert 1000<=cap<=100000
counts={r.service:r['count'] for r in route.groupBy('service').count().collect()}
parts=[]
for service in ['Yellow Taxi','Uber','Lyft']:
    n=counts.get(service,0); assert n>0,f'No eligible rows for {service}'
    part=route.where(F.col('service')==service).select('service','pickup_date','pickup_hour','pickup_weekday','pickup_zone','dropoff_zone','distance_miles','base_fare').withColumn('_r',F.rand(42))
    part=part.where(F.col('_r')<min(1.0,cap*1.5/n)).orderBy('_r').limit(cap).drop('_r')
    parts.append(part)
sample=parts[0].unionByName(parts[1]).unionByName(parts[2])
save(sample,'gold_model_sample'); display(load('gold_model_sample').groupBy('service').count())
display(load('gold_monthly').orderBy('source_month','service'))
