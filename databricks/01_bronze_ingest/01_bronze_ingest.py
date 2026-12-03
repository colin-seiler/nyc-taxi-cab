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

from datetime import date
from pathlib import Path
import requests

start = widget("start_month", "2025-01")
end = widget("end_month", "2025-03")
download = widget("download_if_missing", "yes").lower() == "yes"
assert re.fullmatch(r"\d{4}-\d{2}",start) and re.fullmatch(r"\d{4}-\d{2}",end)
a,b = date.fromisoformat(start+'-01'),date.fromisoformat(end+'-01')
assert date(2019,2,1)<=a<=b<=date(2025,12,1), "Phase 2 historical scope is Feb 2019–Dec 2025"
months=[]
while a<=b:
    months.append(a.strftime('%Y-%m'))
    a=date(a.year+(a.month==12),a.month%12+1,1)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ns}.raw_tlc")
base='https://d37ci6vzurychx.cloudfront.net/trip-data/'
def ensure_file(filename):
    p=Path(volume)/filename
    if p.exists() and p.stat().st_size>8: return str(p)
    if not download: raise FileNotFoundError(f'Upload {filename} to {volume}')
    tmp=p.with_suffix('.part')
    try:
        with requests.get(base+filename,stream=True,timeout=(20,180)) as r:
            r.raise_for_status()
            with tmp.open('wb') as f:
                for block in r.iter_content(2**20): f.write(block)
        # Check both Parquet magic bytes before publishing the file.
        with tmp.open('rb') as f:
            assert f.read(4)==b'PAR1'; f.seek(-4,2); assert f.read(4)==b'PAR1'
        tmp.rename(p)
    except Exception as exc:
        if tmp.exists(): tmp.unlink()
        raise RuntimeError(f'Download failed: {filename}. Use local download_inputs.py and upload to {volume}.') from exc
    return str(p)

# COMMAND ----------
# Keep immutable original Parquet files in the volume. Normalize only names and physical types in Bronze.
# All original columns are retained; new optional columns can appear in later months.
import json
manifest=[]
for source,prefix in [('yellow','yellow_tripdata'),('rideshare','fhvhv_tripdata')]:
    name='bronze_'+source
    for month in months:
        filename=f'{prefix}_{month}.parquet'; path=ensure_file(filename)
        raw=spark.read.parquet(path)
        fields=raw.schema.fields
        lower=[x.name.lower() for x in fields]
        assert len(set(lower))==len(lower),f'Case collision: {filename}'
        expr=[]
        for field in fields:
            c=F.col('`'+field.name+'`'); typ=field.dataType
            if isinstance(typ,(T.TimestampType,T.TimestampNTZType,T.DateType)) or field.name.lower().endswith('_datetime'):
                c=c.cast('timestamp_ntz')
            elif isinstance(typ,T.IntegralType):
                c=c.cast('double') if field.name.lower() not in {'vendorid','pulocationid','dolocationid','ratecodeid','passenger_count','payment_type'} else c.cast('long')
            elif isinstance(typ,T.NumericType):
                c=c.cast('long') if field.name.lower() in {'vendorid','pulocationid','dolocationid','ratecodeid','passenger_count','payment_type'} else c.cast('double')
            else: c=c.cast('string')
            expr.append(c.alias(field.name.lower()))
        bronze=raw.select(*expr).withColumn('source_month',F.lit(month)).withColumn('source_file',F.lit(filename))
        writer=bronze.write.format('delta').mode('overwrite')
        if spark.catalog.tableExists(table(name)):
            writer=writer.option('replaceWhere',f"source_month = '{month}'").option('mergeSchema','true')
        writer.saveAsTable(table(name))
        n=load(name).where(F.col('source_month')==month).count()
        manifest.append((source,month,filename,n,Path(path).stat().st_size,json.dumps(raw.dtypes)))
        print(source,month,n)
# Only publish the active scope after every requested source/month succeeds.
save(spark.createDataFrame(manifest,'source string, source_month string, source_file string, raw_rows long, bytes long, original_schema string'),'bronze_manifest')
save(spark.createDataFrame([(start,end)],'start_month string, end_month string'),'run_scope')
display(load('bronze_manifest').drop('original_schema').orderBy('source','source_month'))
