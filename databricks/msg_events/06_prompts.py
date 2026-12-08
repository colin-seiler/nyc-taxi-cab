# Databricks notebook source
# Setup
import json
import re

from msg_config import N_DAYS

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

# 6.1 Prompt text
HOURS = ["6am", "7am", "8am", "9am", "10am", "11am", "12pm", "1pm", "2pm", "3pm", "4pm", "5pm",
         "6pm", "7pm", "8pm", "9pm", "10pm", "11pm", "12am", "1am", "2am", "3am", "4am", "5am"]

INTRO = "Hourly share of pickups (%) at Penn Station / Madison Square Garden, 6am to 6am."

LABELS = (
    "Possible events at Madison Square Garden:\n"
    "- KNICKS_GAME: a New York Knicks basketball home game\n"
    "- RANGERS_GAME: a New York Rangers hockey home game\n"
    "- CONCERT: a concert or other performance\n"
    "- OTHER: any other event, such as college basketball or a UFC fight\n"
    "- NONE: no event"
)

QUESTIONS = {
    "detailed": (
        LABELS + "\n\n"
        "Which of these took place at Madison Square Garden on this day? Pay close attention to the hour the peak happens. "
        "Answer NONE if none did. "
        "You may list more than one."
    ),
    "coarse": (
        "How many events took place at Madison Square Garden on this day: "
        "NONE, EVENT (one), or TWO_EVENTS (two or more)? Pay close attention to the hour the peak happens."
    ),
}

def sql_text(text):
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n") + "'"

hour_labels = "array(" + ", ".join(f"'{h}'" for h in HOURS) + ")"

def hour_row(shares):
    return f"concat_ws(', ', zip_with({hour_labels}, {shares}, (h, s) -> concat(h, ' ', format_string('%.1f', s * 100), '%')))"

PROMPTS_SQL = """
    SELECT d.service_date, d.weekday, d.period, q.label_set,
           concat(
               {intro}, '\\n\\n',
               'Median ', d.weekday, ' with no event:\\n', {normal_row}, '\\n',
               'Days with no event do vary slightly hour to hour.\\n\\n',
               'This ', d.weekday, ':\\n', {day_row}, '\\n\\n',
               q.question
           ) AS prompt
    FROM {days} d
    JOIN {profiles} p USING (weekday)
    CROSS JOIN (VALUES {questions}) AS q(label_set, question)
"""

prompts = spark.sql(PROMPTS_SQL.format(
    intro=sql_text(INTRO),
    normal_row=hour_row("p.profile_shares"),
    day_row=hour_row("d.hourly_shares"),
    days=table("gold_msg_days"),
    profiles=table("gold_msg_profiles"),
    questions=", ".join(f"('{name}', {sql_text(text)})" for name, text in QUESTIONS.items()),
))
save(prompts, "gold_msg_prompts")

# COMMAND ----------

# 6.2 and 6.3 Reply formats
DETAILED_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "msg_events",
        "strict": True,
        "schema": {
            "type": "object",
            "properties": {
                "reasoning": {"type": "string"},
                "events": {
                    "type": "array",
                    "items": {"type": "string", "enum": ["KNICKS_GAME", "RANGERS_GAME", "CONCERT", "OTHER", "NONE"]},
                },
            },
            "required": ["reasoning", "events"],
            "additionalProperties": False,
        },
    },
}

COARSE_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "msg_event_count",
        "strict": True,
        "schema": {
            "type": "object",
            "properties": {
                "reasoning": {"type": "string"},
                "label": {"type": "string", "enum": ["NONE", "EVENT", "TWO_EVENTS"]},
            },
            "required": ["reasoning", "label"],
            "additionalProperties": False,
        },
    },
}

formats = spark.createDataFrame(
    [
        ("detailed", json.dumps(DETAILED_FORMAT), "reasoning string, events array<string>"),
        ("coarse", json.dumps(COARSE_FORMAT), "reasoning string, label string"),
    ],
    "label_set string, response_format string, reply_schema string",
)
save(formats, "gold_msg_prompt_formats")

# COMMAND ----------

# 6.4 Checks and one rendered prompt per label set

stored = load("gold_msg_prompts")
assert stored.count() == N_DAYS * len(QUESTIONS)
assert stored.where("prompt IS NULL").count() == 0
assert stored.where("prompt RLIKE '20[12][0-9]'").count() == 0, "A prompt contains a year"

for row in stored.where("service_date = DATE'2023-11-08'").orderBy("label_set").collect():
    print(f"===== {row.label_set} =====\n{row.prompt}\n")
