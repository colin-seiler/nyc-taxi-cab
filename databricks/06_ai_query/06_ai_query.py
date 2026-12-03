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

endpoint=widget('ai_endpoint','system.ai.gpt-oss-20b')
assert re.fullmatch(r'[A-Za-z0-9_.-]+',endpoint)
# Airport / Penn-MSG demand monitoring: find unusual days relative to preceding 7 observed days.
series=load('gold_zone_weather').where(F.col('pickup_zone').isin(1,132,138,186)).groupBy('pickup_zone','pickup_date','zone_name','weather_group','precipitation_mm').agg(F.sum('trips').alias('trips'))
w=Window.partitionBy('pickup_zone').orderBy('pickup_date').rowsBetween(-7,-1)
series=series.withColumn('baseline',F.avg('trips').over(w)).withColumn('history_n',F.count('*').over(w)).where((F.col('history_n')==7)&(F.col('baseline')>0)).withColumn('change_pct',F.round((F.col('trips')/F.col('baseline')-1)*100,1))
# Keep a small, auditable batch (not millions of AI calls).
inputs=series.withColumn('expected_direction',F.when(F.col('change_pct')>=0,'UP').otherwise('DOWN')).orderBy(F.abs(F.col('change_pct')).desc(),'pickup_zone','pickup_date').limit(16)
assert inputs.count()>0,'Need at least eight observed days'
save(inputs,'ai_inputs')
context="concat('Zone ', coalesce(zone_name, cast(pickup_zone as string)), '; date ', cast(pickup_date as string), '; trips ', cast(trips as string), '; previous 7 observed days mean ', cast(round(baseline,1) as string), '; percent change ', cast(change_pct as string), '; precipitation mm ', coalesce(cast(precipitation_mm as string),'unknown'))"
prompts={
 'v1':f"concat('Explain this trip demand observation in one short sentence starting UP or DOWN: ', {context})",
 'v2':f"concat('Write one sentence starting UP: or DOWN: using the sign of percent change. Repeat the observed percent change exactly. Mention the recorded weather only as context, never as a cause. State that the data count completed trips, not wait times. Do not invent events or explanations. Evidence: ', {context})"}
for version,prompt in prompts.items():
    out=spark.sql(f"SELECT *, {prompt} AS prompt_text, ai_query('{endpoint}', {prompt}, failOnError => false) AS reply FROM {table('ai_inputs')}")
    save(out,'ai_'+version+'_raw') # Materialize once to avoid repeated model calls.
    flat=load('ai_'+version+'_raw').select('*',F.col('reply.result').cast('string').alias('ai_text'),F.col('reply.errorMessage').alias('ai_error')).drop('reply')
    flat=flat.withColumn('direction_ok',F.coalesce(F.upper(F.regexp_extract('ai_text',r'^\s*(UP|DOWN)\b',1))==F.col('expected_direction'),F.lit(False))).withColumn('pct_mentioned',F.coalesce(F.instr(F.col('ai_text'),F.col('change_pct').cast('string'))>0,F.lit(False)))
    save(flat,'ai_'+version+'_review')
review=load('ai_v1_review').withColumn('prompt_version',F.lit('v1')).unionByName(load('ai_v2_review').withColumn('prompt_version',F.lit('v2')))
summary=review.groupBy('prompt_version').agg(F.count('*').alias('n'),F.sum(F.col('ai_error').isNull().cast('int')).alias('no_endpoint_error'),F.sum((F.col('direction_ok')&F.col('pct_mentioned')).cast('int')).alias('basic_grounding_pass'))
save(summary,'ai_prompt_metrics'); display(load('ai_prompt_metrics'))
ranked=load('ai_prompt_metrics').orderBy(F.desc('basic_grounding_pass'),F.desc('no_endpoint_error'),F.desc('prompt_version')).first()
assert ranked.basic_grounding_pass>0,'No usable AI result; check endpoint access, model output, or prompt and rerun'
# Basic automated checks are not proof of faithful explanation. Human verification is required before presenting.
save(review.where((F.col('prompt_version')==ranked.prompt_version)&F.col('direction_ok')&F.col('pct_mentioned')&F.col('ai_error').isNull()),'ai_selected_review')
display(load('ai_selected_review').select('zone_name','pickup_date','change_pct','ai_text','prompt_version'))
