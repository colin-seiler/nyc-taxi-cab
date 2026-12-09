# Databricks notebook source
# MAGIC %pip install beautifulsoup4 lxml

# COMMAND ----------

# Setup
import io
import json
import os
import re

import pandas as pd
from bs4 import BeautifulSoup
from pyspark.sql import functions as F, types as T

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"
events_dir = f"/Volumes/{catalog}/{schema}/raw_tlc/events"

def table(name):
    return f"{namespace}.`{name}`"

def load(name):
    return spark.table(table(name))

# COMMAND ----------

# Helpers
def latest_files(source):
    folder = f"{events_dir}/{source}"
    newest = {}
    for file in sorted(os.listdir(folder)):
        newest[file.split("_pulled_")[0]] = f"{folder}/{file}"
    return [newest[name] for name in sorted(newest)]

def read_text(path):
    with open(path, encoding="utf-8") as f:
        return f.read()

def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)

def tables_as_text(html, match, header=None):
    found = []
    for tag in BeautifulSoup(html, "lxml").find_all("table"):
        if tag.find("table") or match not in tag.get_text():
            continue
        one = io.StringIO(str(tag))
        width = pd.read_html(one, header=header)[0].shape[1]
        one.seek(0)
        found.append(pd.read_html(
            one, header=header, thousands=None, keep_default_na=False,
            converters={i: str for i in range(width)},
        )[0])
    return found

def text_value(value):
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    if value is None or value is pd.NA or (isinstance(value, float) and value != value):
        return None
    return str(value)

def column_name(name):
    if str(name) == "#":
        return "number"
    cleaned = re.sub(r"[^0-9a-zA-Z]+", "_", str(name)).strip("_").lower()
    assert cleaned, f"Column {name!r} has no usable name"
    return cleaned

def save_bronze(name, parse, source):
    frames = []
    for path in latest_files(source):
        rows = parse(path)
        print(f"{path} | {len(rows)} rows")
        frames.append(rows.assign(source_file=path, source_row=range(len(rows))))
    rows = pd.concat(frames, ignore_index=True)
    rows.columns = [column_name(c) for c in rows.columns]
    assert rows.columns.is_unique, f"Column names collide after cleaning: {list(rows.columns)}"
    rows = pd.DataFrame({c: [text_value(v) for v in rows[c]] for c in rows.columns}, dtype=object)

    text_schema = T.StructType([T.StructField(c, T.StringType()) for c in rows.columns])
    (
        spark.createDataFrame(rows, schema=text_schema)
        .withColumn("ingested_at", F.current_timestamp())
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(table(name))
    )
    written = load(name).count()
    assert written == len(rows), f"{name}: wrote {written} rows, parsed {len(rows)}"
    print(f"{name}: {written} rows from {len(frames)} files\n")

# COMMAND ----------

# 2.1 Knicks
def parse_knicks(path):
    soup = BeautifulSoup(read_text(path), "lxml")
    rows = []
    for table_id in ("games", "games_playoffs"):
        tag = soup.find("table", id=table_id)
        if tag is None:
            continue
        for tr in tag.tbody.find_all("tr"):
            row = {"table_id": table_id}
            row.update({cell.get("data-stat"): cell.get_text(strip=True) for cell in tr.find_all(["th", "td"])})
            rows.append(row)
    return pd.DataFrame(rows)

save_bronze("bronze_knicks", parse_knicks, "knicks")

# COMMAND ----------

# 2.1 Rangers
def parse_rangers(path):
    return pd.json_normalize(read_json(path)["games"])

save_bronze("bronze_rangers", parse_rangers, "rangers")

# COMMAND ----------

# 2.1 Big East
def parse_big_east(path):
    found = tables_as_text(read_text(path), "Matchup", header=0)
    assert len(found) == 1, f"Expected one schedule table in {path}, found {len(found)}"
    return found[0]

save_bronze("bronze_big_east", parse_big_east, "big_east")

# COMMAND ----------

# 2.1 NCAA
def parse_ncaa(path):
    soup = BeautifulSoup(read_text(path), "lxml")
    rows = []
    for item in soup.find_all("li"):
        if item.find_parent("li") is not None:
            continue
        section = item.find_parent("section")
        heading = section.find(["h2", "h3", "h4"]) if section else None
        heading_text = heading.get_text(" ", strip=True) if heading else ""
        if "venue" not in heading_text.lower():
            continue
        round_label = item.find_previous("p")
        rows.append({
            "section_heading": heading_text,
            "round_label": round_label.get_text(" ", strip=True) if round_label else None,
            "item_text": item.get_text(" ", strip=True),
        })
    return pd.DataFrame(rows)

save_bronze("bronze_ncaa", parse_ncaa, "ncaa")

# COMMAND ----------

# 2.1 UFC
# AI USAGE: I used AI here to help fix the df building. Pandas would not take the table from HTML
# Itsuggested we fix a part of the page where the rowspan='2data-sorted-value=""' instead of '2',
# It suggested the re text fix and I enacted it. It fixed one cell covering two rows, like you might see in
# a stretched wikipedia table
BROKEN_ROWSPAN = re.compile(r"rowspan='(\d+)data-sort-value=\"\"'")

def parse_ufc(path):
    html, repaired = BROKEN_ROWSPAN.subn(r'rowspan="\1"', read_text(path))
    print(f"repaired {repaired} malformed rowspan attributes in memory")
    found = tables_as_text(html, "Venue", header=0)
    return pd.concat([t.assign(table_index=i) for i, t in enumerate(found)], ignore_index=True)

save_bronze("bronze_ufc", parse_ufc, "ufc")

# COMMAND ----------

# 2.1 Concerts
def parse_concerts(path):
    return pd.json_normalize(read_json(path).get("setlist", []))

save_bronze("bronze_concerts", parse_concerts, "concerts")

# COMMAND ----------

# 2.2 New-data report
checks = {
    "bronze_knicks": {
        "key": ["table_id", "g", "source_file"],
        "header_rows": F.col("date_game") == "Date",
        "impossible": {
            "date_game not 'Day, Mon d, yyyy'":
                F.expr("try_to_date(regexp_replace(date_game, '^[A-Za-z]+, ', ''), 'MMM d, yyyy')").isNull(),
            "game_location not blank, @ or N": ~F.coalesce(F.col("game_location"), F.lit("")).isin("", "@", "N"),
        },
    },
    "bronze_rangers": {
        "key": ["id"],
        "impossible": {
            "gamedate not yyyy-MM-dd": F.expr("try_to_date(gamedate, 'yyyy-MM-dd')").isNull(),
            "gametype not 1, 2 or 3": ~F.col("gametype").isin("1", "2", "3"),
            "venue missing": F.col("venue_default").isNull(),
        },
    },
    "bronze_big_east": {
        "key": None,
        "impossible": {"matchup missing": F.col("matchup").isNull() | (F.col("matchup") == "")},
    },
    "bronze_ncaa": {
        "key": None,
        "impossible": {"item has no month name": ~F.col("item_text").rlike("(March|April)")},
    },
    "bronze_ufc": {
        "key": ["event", "date"],
        "impossible": {"date not 'Mon d, yyyy'": F.expr("try_to_date(date, 'MMM d, yyyy')").isNull()},
    },
    "bronze_concerts": {
        "key": ["id"],
        "impossible": {
            "eventdate not dd-MM-yyyy": F.expr("try_to_date(eventdate, 'dd-MM-yyyy')").isNull(),
            "venue not 23d63cc7": F.col("venue_id") != "23d63cc7",
        },
    },
}

for name, check in checks.items():
    df = load(name)
    content = [c for c in df.columns if c not in ("source_file", "ingested_at")]
    if "header_rows" in check:
        print(f"{name}: {df.where(check['header_rows']).count()} repeated header rows (dropped in Silver)")
        df = df.where(~check["header_rows"])

    print(f"=== {name}: {df.count()} rows x {len(df.columns)} columns")
    print("dtypes:", sorted({dtype for _, dtype in df.dtypes}))
    print("exact duplicate rows:", df.count() - df.dropDuplicates(content).count())
    if check["key"]:
        repeated = df.groupBy(*check["key"]).count().where("count > 1").count()
        print(f"repeated keys {check['key']}: {repeated}")
    for label, condition in check["impossible"].items():
        print(f"impossible, {label}: {df.where(condition).count()}")

    display(df.select([
        F.sum((F.col(c).isNull() | (F.trim(F.col(c)) == "")).cast("int")).alias(c) for c in content
    ]))
