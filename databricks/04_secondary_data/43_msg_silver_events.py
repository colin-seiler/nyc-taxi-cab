# Databricks notebook source
# Setup
import re

from pyspark.sql import functions as F

import os
import sys
sys.path.append(os.path.abspath(".."))  # msg_config.py sits in databricks/
from msg_config import FIRST_DAY, LAST_DAY

def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()

catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

namespace = f"`{catalog}`.`{schema}`"
spark.conf.set("spark.sql.session.timeZone", "UTC")

def table(name):
    return f"{namespace}.`{name}`"

def load(name):
    return spark.table(table(name))

# COMMAND ----------

# 3.1 to 3.3 One row per game, set or setlist

SOURCE_SQL = {
    "knicks": """
        SELECT try_to_date(regexp_replace(date_game, '^[A-Za-z]+, ', ''), 'MMM d, yyyy') AS event_date,
               'KNICKS_GAME' AS event_type,
               concat('vs ', opp_name, IF(table_id = 'games_playoffs', ' (playoffs)', '')) AS detail,
               date_format(try_to_timestamp(upper(concat(game_start_time, 'm')), 'h:mma'), 'HH:mm') AS start_time_local
        FROM {bronze}bronze_knicks
        WHERE date_game <> 'Date' AND coalesce(game_location, '') = ''
    """,
    "rangers": """
        SELECT try_to_date(gamedate, 'yyyy-MM-dd') AS event_date,
               'RANGERS_GAME' AS event_type,
               concat('vs ', awayteam_abbrev, IF(gametype = '3', ' (playoffs)', '')) AS detail,
               date_format(from_utc_timestamp(
                   try_to_timestamp(starttimeutc, "yyyy-MM-dd'T'HH:mm:ss'Z'"), 'America/New_York'), 'HH:mm'
               ) AS start_time_local
        FROM {bronze}bronze_rangers
        WHERE venue_default = 'Madison Square Garden' AND gametype IN ('2', '3')
    """,
    "big_east": """
        WITH tagged AS (
            SELECT *,
                   regexp_extract(source_file, '/([0-9]{{4}})_pulled_', 1) AS year,
                   nullif(regexp_extract(game, ', ([A-Za-z]+ [0-9]{{1,2}})$', 1), '') AS round_day
            FROM {bronze}bronze_big_east
        ),
        filled AS (
            SELECT *,
                   last(round_day, true) OVER (
                       PARTITION BY source_file ORDER BY cast(source_row AS INT)
                       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                   ) AS game_day
            FROM tagged
        )
        SELECT try_to_date(concat(game_day, ' ', year), 'MMMM d yyyy') AS event_date,
               'OTHER' AS event_type,
               concat('Big East: ', matchup) AS detail,
               date_format(try_to_timestamp(
                   upper(regexp_extract(time, '([0-9]{{1,2}}:[0-9]{{2}} [ap]m)', 1)), 'h:mm a'), 'HH:mm'
               ) AS start_time_local
        FROM filled
        WHERE game RLIKE '^[0-9]+$' AND lower(score) NOT LIKE '%cancel%'
    """,
    "ncaa": """
        WITH msg AS (
            SELECT regexp_extract(source_file, '/([0-9]{{4}})_pulled_', 1) AS year,
                   regexp_extract(item_text, '(March|April) ([0-9]{{1,2}}) and ([0-9]{{1,2}})', 1) AS month,
                   regexp_extract(item_text, '(March|April) ([0-9]{{1,2}}) and ([0-9]{{1,2}})', 2) AS day1,
                   regexp_extract(item_text, '(March|April) ([0-9]{{1,2}}) and ([0-9]{{1,2}})', 3) AS day2,
                   round_label
            FROM {bronze}bronze_ncaa
            WHERE item_text LIKE '%Madison Square Garden%' AND section_heading NOT LIKE 'Original%'
        )
        SELECT try_to_date(concat(month, ' ', day, ' ', year), 'MMMM d yyyy') AS event_date,
               'OTHER' AS event_type,
               concat('NCAA: ', round_label) AS detail,
               CAST(NULL AS STRING) AS start_time_local
        FROM msg LATERAL VIEW explode(array(day1, day2)) days AS day
    """,
    "ufc": """
        SELECT try_to_date(date, 'MMM d, yyyy') AS event_date,
               'OTHER' AS event_type,
               concat('UFC: ', event) AS detail,
               CAST(NULL AS STRING) AS start_time_local
        FROM {bronze}bronze_ufc
        WHERE venue = 'Madison Square Garden'
    """,
    "concerts": """
        SELECT try_to_date(eventdate, 'dd-MM-yyyy') AS event_date,
               'CONCERT' AS event_type,
               artist_name AS detail,
               CAST(NULL AS STRING) AS start_time_local
        FROM {bronze}bronze_concerts
    """,
}

items = None
for source, sql in SOURCE_SQL.items():
    rows = spark.sql(sql.format(bronze=f"{namespace}.")).withColumn("source", F.lit(source))
    unparsed = rows.where(F.col("event_date").isNull()).count()
    assert unparsed == 0, f"{source}: {unparsed} rows with an unparsed date"
    items = rows if items is None else items.unionByName(rows)

items = items.where(F.col("event_date").between(FIRST_DAY, LAST_DAY))
items.createOrReplaceTempView("msg_items")
display(items.groupBy("source").count().orderBy("source"))

# COMMAND ----------

# 3.4 to 3.6 One row per day and source

silver = spark.sql(f"""
    SELECT event_date,
           event_type,
           source,
           concat_ws(' | ', array_sort(collect_set(detail))) AS event_name,
           count(*) AS n_items,
           min(start_time_local) AS start_time_local,
           (source = 'knicks' AND event_date BETWEEN '2020-04-01' AND '2021-02-22')
               OR (source = 'rangers' AND event_date BETWEEN '2020-04-01' AND '2021-02-25') AS no_fans
    FROM msg_items
    GROUP BY event_date, event_type, source
""")
silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table("silver_msg_events"))
events = load("silver_msg_events")
display(events.groupBy("event_type", "source").count().orderBy("event_type", "source"))

# COMMAND ----------

# 3.7 Checks

assert events.count() == events.dropDuplicates(["event_date", "source"]).count(), "Repeated (event_date, source)"
assert events.where(~F.col("event_date").between(FIRST_DAY, LAST_DAY)).count() == 0, "Event outside the range"

season_counts = spark.sql("""
    SELECT source,
           IF(month(event_date) >= 9, year(event_date), year(event_date) - 1) AS season_start,
           count(*) AS home_regular_season_games,
           min(event_date) AS first_game,
           max(event_date) AS last_game
    FROM msg_items
    WHERE source IN ('knicks', 'rangers') AND detail NOT LIKE '%(playoffs)'
    GROUP BY 1, 2
    ORDER BY 1, 2
""")
display(season_counts)
late_2020 = season_counts.where("season_start = 2019 AND last_game > '2020-03-12'").count()
assert late_2020 == 0, "A 2019-20 home game falls after the Mar 2020 shutdown"

big_east_2020 = sorted(r.event_date.isoformat() for r in events.where("source = 'big_east' AND year(event_date) = 2020").collect())
assert big_east_2020 == ["2020-03-11", "2020-03-12"], big_east_2020
ncaa_days = sorted(r.event_date.isoformat() for r in events.where("source = 'ncaa'").collect())
assert ncaa_days == ["2023-03-23", "2023-03-25"], ncaa_days

print("Events from Mar 2020 to Feb 2021 (only Knicks and Rangers games expected):")
display(events.where("event_date BETWEEN '2020-03-13' AND '2021-02-28'").groupBy("source", "no_fans").count())

print("Days with a concert and a game (kept as is):")
display(spark.sql(f"""
    SELECT event_date, collect_list(source) AS sources, collect_list(event_name) AS names
    FROM {table('silver_msg_events')}
    GROUP BY event_date
    HAVING array_contains(collect_list(event_type), 'CONCERT')
       AND (array_contains(collect_list(event_type), 'KNICKS_GAME') OR array_contains(collect_list(event_type), 'RANGERS_GAME'))
    ORDER BY event_date
"""))