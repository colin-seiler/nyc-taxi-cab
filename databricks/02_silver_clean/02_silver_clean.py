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

from functools import reduce
scope=load('run_scope').first(); start,end=scope.start_month,scope.end_month
manifest=load('bronze_manifest')

def make(source):
    raw=load('bronze_'+source).where(F.col('source_month').between(start,end))
    yellow=source=='yellow'
    pick='tpep_pickup_datetime' if yellow else 'pickup_datetime'
    drop='tpep_dropoff_datetime' if yellow else 'dropoff_datetime'
    distance='trip_distance' if yellow else 'trip_miles'
    fare='fare_amount' if yellow else 'base_passenger_fare'
    tip='tip_amount' if yellow else 'tips'
    def optional(name, typ):
        return F.col(name).cast(typ) if name in raw.columns else F.lit(None).cast(typ)
    service=F.lit('Yellow Taxi') if yellow else F.when(F.col('hvfhs_license_num')=='HV0003','Uber').when(F.col('hvfhs_license_num')=='HV0005','Lyft')
    df=raw.select('source_month','source_file',service.alias('service'),F.col(pick).cast('timestamp_ntz').alias('pickup_ts'),F.col(drop).cast('timestamp_ntz').alias('dropoff_ts'),F.col(distance).cast('double').alias('distance_miles'),F.col(fare).cast('double').alias('base_fare'),optional(tip,'double').alias('tip'),optional('total_amount','double').alias('taxi_total'),optional('pulocationid','long').alias('pickup_zone'),optional('dolocationid','long').alias('dropoff_zone'),optional('passenger_count','long').alias('passenger_count'))
    df=df.withColumn('duration_min',(F.unix_timestamp('dropoff_ts')-F.unix_timestamp('pickup_ts'))/60.0)
    rules={'provider':F.col('service').isNotNull(), 'month':F.date_format('pickup_ts','yyyy-MM')==F.col('source_month'), 'time_order':F.col('dropoff_ts')>F.col('pickup_ts'), 'distance':F.col('distance_miles').between(0,120)&(F.col('distance_miles')>0)&~F.isnan('distance_miles'), 'duration':F.col('duration_min').between(1,360), 'fare':F.col('base_fare').between(0,1000)&~F.isnan('base_fare')}
    if yellow: rules['total']=F.col('taxi_total').between(0,1000)&~F.isnan('taxi_total')
    rules={k:F.coalesce(v,F.lit(False)) for k,v in rules.items()}
    valid=reduce(lambda a,b:a&b,rules.values())
    diag=df.groupBy('source_month').agg(F.count('*').alias('raw_rows'),F.sum(valid.cast('long')).alias('clean_rows'),*[F.sum((~r).cast('long')).alias('failed_'+k) for k,r in rules.items()])
    diag=diag.withColumn('source',F.lit(source)).withColumn('removed_rows',F.col('raw_rows')-F.col('clean_rows'))
    save(diag,'quality_'+source)
    clean=df.where(valid).withColumn('pickup_date',F.to_date('pickup_ts')).withColumn('pickup_hour',F.hour('pickup_ts')).withColumn('pickup_weekday',((F.dayofweek('pickup_ts')+5)%7+1).cast('int'))
    save(clean,'silver_'+source)
    # Validate against the unfiltered Bronze manifest and actual Silver row count.
    got=load('silver_'+source).groupBy('source_month').count().withColumnRenamed('count','actual_clean')
    expected=manifest.where(F.col('source')==source).select('source_month',F.col('raw_rows').alias('manifest_raw'))
    check=load('quality_'+source).join(expected,'source_month','full').join(got,'source_month','left')
    assert check.where(F.col('manifest_raw').isNull()|F.col('raw_rows').isNull()|(F.col('raw_rows')!=F.col('manifest_raw'))|(F.col('clean_rows')!=F.coalesce(F.col('actual_clean'),F.lit(0)))).count()==0, 'Row count mismatch'
    display(check.orderBy('source_month'))
make('yellow'); make('rideshare')
