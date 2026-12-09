# Databricks notebook source
# Setup
import re
import time
import uuid

import os
import sys
sys.path.append(os.path.abspath(".."))  # msg_config.py sits in databricks/
from msg_config import AI_MODEL, TEST_MONTH

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

scope = widget("scope", TEST_MONTH)
assert scope == "all" or re.fullmatch(r"[0-9]{4}-[0-9]{2}", scope), "scope is a month like 2023-03, or all"

namespace = f"`{catalog}`.`{schema}`"

def table(name):
    return f"{namespace}.`{name}`"

def load(name):
    return spark.table(table(name))

# COMMAND ----------

# 7.1 and 7.2 Call the model for every test day without a parsed reply

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {table('gold_msg_ai_raw')} (
        service_date DATE, label_set STRING, prompt STRING,
        ai_json STRING, ai_error STRING, parsed_ok BOOLEAN, called_at TIMESTAMP, run_id STRING
    )
""")

month_filter = "" if scope == "all" else f"AND date_format(p.service_date, 'yyyy-MM') = '{scope}'"
FIELDS = {"detailed": "events", "coarse": "label"}

run_id = str(uuid.uuid4())
calls = 0
wall_start = time.time()

for fmt in load("gold_msg_prompt_formats").collect():
    todo = spark.sql(f"""
        SELECT p.service_date, p.label_set, p.prompt
        FROM {table('gold_msg_prompts')} p
        WHERE p.period = 'test' AND p.label_set = '{fmt.label_set}' {month_filter}
          AND NOT EXISTS (
              SELECT 1 FROM {table('gold_msg_ai_raw')} r
              WHERE r.service_date = p.service_date AND r.label_set = p.label_set AND r.prompt = p.prompt AND r.parsed_ok
          )
    """)
    todo.createOrReplaceTempView("todo")
    n = todo.count()
    print(f"{fmt.label_set}: {n} calls")
    if n == 0:
        continue
    calls += n
    spark.sql(f"""
        INSERT INTO {table('gold_msg_ai_raw')}
        SELECT service_date, label_set, prompt,
               reply.result AS ai_json,
               reply.errorMessage AS ai_error,
               coalesce(reply.errorMessage IS NULL
                        AND from_json(reply.result, '{fmt.reply_schema}').{FIELDS[fmt.label_set]} IS NOT NULL, false) AS parsed_ok,
               current_timestamp() AS called_at,
               '{run_id}' AS run_id
        FROM (
            SELECT *,
                   ai_query('{AI_MODEL}', prompt,
                            responseFormat => '{fmt.response_format}',
                            modelParameters => named_struct('temperature', 0.0),
                            failOnError => false) AS reply
            FROM todo
        )
    """)

wall_seconds = time.time() - wall_start

# COMMAND ----------

# 7.1 Run report: errors, parse rate, time per call

display(spark.sql(f"""
    SELECT label_set,
           count(*) AS calls,
           count_if(ai_error IS NOT NULL) AS endpoint_errors,
           count_if(ai_error IS NULL AND NOT parsed_ok) AS unparseable,
           round(avg(CAST(parsed_ok AS INT)), 3) AS parse_rate
    FROM {table('gold_msg_ai_raw')}
    WHERE run_id = '{run_id}'
    GROUP BY label_set
"""))
display(spark.sql(f"""
    SELECT ai_error, count(*) AS n
    FROM {table('gold_msg_ai_raw')}
    WHERE run_id = '{run_id}' AND ai_error IS NOT NULL
    GROUP BY ai_error
"""))
if calls:
    remaining = spark.sql(f"""
        SELECT count(*) FROM {table('gold_msg_prompts')} p
        WHERE p.period = 'test' AND NOT EXISTS (
            SELECT 1 FROM {table('gold_msg_ai_raw')} r
            WHERE r.service_date = p.service_date AND r.label_set = p.label_set AND r.prompt = p.prompt AND r.parsed_ok
        )
    """).first()[0]
    print(f"{calls} calls in {wall_seconds:.0f} s, {wall_seconds / calls:.2f} s per call")
    print(f"{remaining} test prompts still without a parsed reply: about {remaining * wall_seconds / calls / 60:.0f} minutes at this rate")

# COMMAND ----------

# One row per day: latest parsed answers to the current prompts next to the truth

spark.sql(f"""
    CREATE OR REPLACE TABLE {table('gold_msg_ai_review')} AS
    WITH latest AS (
        SELECT r.service_date, r.label_set, r.ai_json,
               row_number() OVER (PARTITION BY r.service_date, r.label_set ORDER BY r.called_at DESC) AS rn
        FROM {table('gold_msg_ai_raw')} r
        JOIN {table('gold_msg_prompts')} p
          ON p.service_date = r.service_date AND p.label_set = r.label_set AND p.prompt = r.prompt
        WHERE r.parsed_ok
    )
    SELECT d.service_date, d.weekday, d.no_fans, d.events_held,
           d.true_events, from_json(det.ai_json, 'events array<string>').events AS ai_events,
           d.true_coarse, from_json(co.ai_json, 'label string').label AS ai_coarse,
           from_json(det.ai_json, 'reasoning string').reasoning AS detailed_reasoning,
           from_json(co.ai_json, 'reasoning string').reasoning AS coarse_reasoning
    FROM {table('gold_msg_days')} d
    JOIN latest det ON det.service_date = d.service_date AND det.label_set = 'detailed' AND det.rn = 1
    JOIN latest co ON co.service_date = d.service_date AND co.label_set = 'coarse' AND co.rn = 1
    WHERE d.period = 'test'
""")
display(load("gold_msg_ai_review").orderBy("service_date"))
