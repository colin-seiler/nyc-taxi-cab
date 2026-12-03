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

from pathlib import Path
# Run download_inputs.py --reference-only locally if outbound access is restricted; upload both CSVs.
for f in ['taxi_zone_lookup.csv','nyc_weather_daily.csv']:
    assert Path(volume,f).exists(),f'Upload {f} to {volume}; see download_inputs.py --reference-only'
zone=spark.read.option('header',True).csv(volume+'/taxi_zone_lookup.csv').select(F.col('LocationID').cast('long').alias('zone_id'),F.col('Borough').alias('borough'),F.col('Zone').alias('zone_name'))
weather=spark.read.option('header',True).csv(volume+'/nyc_weather_daily.csv').select(F.to_date('date').alias('weather_date'),F.col('temperature_mean_c').cast('double'),F.col('precipitation_mm').cast('double'))
assert zone.groupBy('zone_id').count().where('count != 1 OR zone_id IS NULL').count()==0
assert weather.groupBy('weather_date').count().where('count != 1 OR weather_date IS NULL').count()==0
assert weather.where('temperature_mean_c IS NULL OR precipitation_mm IS NULL OR precipitation_mm < 0').count()==0
save(zone,'ref_zones'); save(weather,'ref_weather')
# Retrospective weather for descriptive analysis; yesterday's observation for fare modeling to avoid future leakage.
zd=load('gold_zone_daily').join(zone,F.col('pickup_zone')==F.col('zone_id'),'left').drop('zone_id').join(weather,F.col('pickup_date')==F.col('weather_date'),'left').drop('weather_date')
zd=zd.withColumn('weather_group',F.when(F.col('precipitation_mm').isNull(),'Unknown').when(F.col('precipitation_mm')>=1,'Wet (>=1 mm)').otherwise('Dry (<1 mm)'))
save(zd,'gold_zone_weather')
model=load('gold_model_sample').join(weather,F.date_sub(F.col('pickup_date'),1)==F.col('weather_date'),'left').drop('weather_date').withColumnRenamed('temperature_mean_c','prev_temperature_c').withColumnRenamed('precipitation_mm','prev_precipitation_mm')
save(model,'gold_model_weather')
for t,c in [('gold_zone_weather','precipitation_mm'),('gold_model_weather','prev_precipitation_mm')]:
    check=load(t).agg(F.count('*').alias('rows'),F.sum(F.col(c).isNull().cast('long')).alias('missing_weather')).first()
    print(t,check); assert check.rows>0 and check.missing_weather==0,'Weather coverage incomplete; download full active range including previous day'
