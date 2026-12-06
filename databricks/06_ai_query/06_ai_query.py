# Databricks notebook source
from pyspark.sql import functions as F, types as T, Window
import re


def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()


catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"
volume = f"/Volumes/{catalog}/{schema}/raw_tlc"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")

# TLC timestamps are local wall-clock times. A UTC session time zone stops Spark from shifting them.
spark.conf.set("spark.sql.session.timeZone", "UTC")

def table(name):
    return f"{namespace}.`{name}`"


def load(name):
    return spark.table(table(name))


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table(name))

# COMMAND ----------

import json

ai_endpoint = widget("ai_endpoint", "system.ai.gpt-oss-20b")
assert re.fullmatch(r"[A-Za-z0-9_.-]+", ai_endpoint)

# Pickup zones to monitor (TLC zone lookup):
# 1 Newark Airport, 132 JFK Airport, 138 LaGuardia Airport, 186 Penn Station/Madison Sq West
HUB_ZONES = [1, 132, 138, 186]
BASELINE_DAYS = 7   # each day is compared with the mean of the observed days before it
MAX_AI_ROWS = 16    # small, auditable batch instead of millions of AI calls

# COMMAND ----------

# Find unusual days

# Total trips per zone per day, summed across Yellow Taxi, Uber and Lyft.
daily_trips = (
    load("gold_zone_weather")
    .where(F.col("pickup_zone").isin(HUB_ZONES))
    .groupBy("pickup_zone", "pickup_date", "zone_name", "weather_group", "precipitation_mm")
    .agg(F.sum("trips").alias("trips"))
)

# The rows just before each day. Rows, not calendar days: a missing date stretches the window further back.
previous_week = (
    Window.partitionBy("pickup_zone")
    .orderBy("pickup_date")
    .rowsBetween(-BASELINE_DAYS, -1)
)

daily_change = (
    daily_trips
    .withColumn("baseline", F.avg("trips").over(previous_week))
    .withColumn("history_n", F.count("*").over(previous_week))
    .where((F.col("history_n") == BASELINE_DAYS) & (F.col("baseline") > 0))  # only days with a full window
    .withColumn("change_pct", F.round((F.col("trips") / F.col("baseline") - 1) * 100, 1))
)

# The biggest swings in either direction become the AI inputs.
ai_inputs = (
    daily_change
    .withColumn("expected_direction", F.when(F.col("change_pct") >= 0, "UP").otherwise("DOWN"))
    .orderBy(F.abs(F.col("change_pct")).desc(), "pickup_zone", "pickup_date")
    .limit(MAX_AI_ROWS)
)
assert ai_inputs.count() > 0, "Need at least eight observed days"
save(ai_inputs, "ai_inputs")

# SQL expression that turns one ai_inputs row into a line of evidence, for example:
# Zone JFK Airport; date 2025-01-20; trips 30512; previous 7 observed days mean 55476.3; percent change -45.0; precipitation mm 12.4
evidence_sql = """concat(
    'Zone ', coalesce(zone_name, cast(pickup_zone as string)),
    '; date ', cast(pickup_date as string),
    '; trips ', cast(trips as string),
    '; previous 7 observed days mean ', cast(round(baseline, 1) as string),
    '; percent change ', cast(change_pct as string),
    '; precipitation mm ', coalesce(cast(precipitation_mm as string), 'unknown')
)"""

# Two prompts on the same evidence: v1 is loose, v2 spells out the rules.
prompt_instructions = {
    "v1": "Explain this trip demand observation. Give its direction (UP or DOWN), its percent change, and one short sentence: ",
    "v2": (
        "Set direction to UP if the percent change is zero or positive, otherwise DOWN. "
        "Copy the observed percent change exactly into percent_change. "
        "Write one sentence that mentions the recorded weather only as context, never as a cause, "
        "and states that the data count completed trips, not wait times. "
        "Do not invent events or explanations. Evidence: "
    ),
}
prompts = {
    version: f"concat('{instruction}', {evidence_sql})"
    for version, instruction in prompt_instructions.items()
}

# Changing response to be structured format
# The model must answer with exactly these three fields, so the checks below compare values instead of searching text.
response_format = json.dumps({
    "type": "json_schema",
    "json_schema": {
        "name": "demand_note",
        "strict": True,
        "schema": {
            "type": "object",
            "properties": {
                "direction": {"type": "string", "enum": ["UP", "DOWN"]},
                "percent_change": {"type": "number"},
                "sentence": {"type": "string"},
            },
            "required": ["direction", "percent_change", "sentence"],
            "additionalProperties": False,
        },
    },
})
reply_schema = "direction string, percent_change double, sentence string"

for version, prompt in prompts.items():
    # Call the model once and save the replies right away, so reruns never pay for the same calls twice.
    replies = spark.sql(f"""
        SELECT *,
               {prompt} AS prompt_text,
               ai_query('{ai_endpoint}', {prompt},
                        responseFormat => '{response_format}',
                        failOnError => false) AS reply
        FROM {table('ai_inputs')}
    """)
    save(replies, f"ai_{version}_raw")
    raw = load(f"ai_{version}_raw")

    # With failOnError => false, reply has two fields: response and errorMessage. The docs do not say whether
    # response is a JSON string or an already-parsed struct when responseFormat is set, so accept either.
    response = F.col("reply.response")
    if not isinstance(raw.schema["reply"].dataType["response"].dataType, T.StringType):
        response = F.to_json(response)

    review = (
        raw
        .select("*", response.alias("ai_json"), F.col("reply.errorMessage").alias("ai_error"))
        .drop("reply")
        .withColumn("ai", F.from_json("ai_json", reply_schema))
        .select(
            "*",
            F.col("ai.direction").alias("ai_direction"),
            F.col("ai.percent_change").alias("ai_percent_change"),
            F.col("ai.sentence").alias("ai_text"),
        )
        .drop("ai")
        # How far the model's number is from the true one.
        .withColumn("pct_error", F.col("ai_percent_change") - F.col("change_pct"))
        # Both checks are False when a value is missing (endpoint error or unparseable reply).
        .withColumn(
            "direction_ok",
            F.coalesce(F.upper(F.trim("ai_direction")) == F.col("expected_direction"), F.lit(False)),
        )
        # change_pct is rounded to 1 decimal, so the model must match at 1 decimal.
        .withColumn(
            "pct_ok",
            F.coalesce(F.round("ai_percent_change", 1) == F.col("change_pct"), F.lit(False)),
        )
    )
    save(review, f"ai_{version}_review")

# COMMAND ----------

# Compare the prompts and keep the winner's passing replies

all_reviews = (
    load("ai_v1_review").withColumn("prompt_version", F.lit("v1"))
    .unionByName(load("ai_v2_review").withColumn("prompt_version", F.lit("v2")))
)
passes_both_checks = F.col("direction_ok") & F.col("pct_ok")

prompt_metrics = all_reviews.groupBy("prompt_version").agg(
    F.count("*").alias("n"),
    F.sum(F.col("ai_error").isNull().cast("int")).alias("no_endpoint_error"),
    F.sum(F.col("ai_percent_change").isNotNull().cast("int")).alias("parsed_ok"),
    F.sum(passes_both_checks.cast("int")).alias("basic_grounding_pass"),
    F.avg(F.abs("pct_error")).alias("mean_abs_pct_error"),
)
save(prompt_metrics, "ai_prompt_metrics")
display(load("ai_prompt_metrics"))

# Winner: most replies passing both checks, then most replies without an endpoint error. Ties go to v2.
best_prompt = (
    load("ai_prompt_metrics")
    .orderBy(F.desc("basic_grounding_pass"), F.desc("no_endpoint_error"), F.desc("prompt_version"))
    .first()
)
assert best_prompt.basic_grounding_pass > 0, \
    "No usable AI result; check endpoint access, model output, or prompt and rerun"

# Basic automated checks are not proof of faithful explanation. Human verification is required before presenting.
selected = all_reviews.where(
    (F.col("prompt_version") == best_prompt.prompt_version)
    & passes_both_checks
    & F.col("ai_error").isNull()
)
save(selected, "ai_selected_review")
display(
    load("ai_selected_review")
    .select("zone_name", "pickup_date", "change_pct", "ai_percent_change", "ai_text", "prompt_version")
)
