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

# Final story notebook: display tables and native Databricks visualizations.
# COMMAND ----------
# MAGIC %md
# MAGIC # NYC Taxi vs Rideshare — Phase 3 results
# MAGIC Read the evidence in order. Create native visualizations on each result using the suggested axes.
# MAGIC Base fares are not total bills. Completed pickups are not availability or wait-time measurements.
# COMMAND ----------
from functools import reduce

# Cleaning totals across all months, per source.
QUALITY_COLUMNS = ["source", "raw_rows", "clean_rows", "removed_rows"]
quality = (
    load("quality_yellow").select(*QUALITY_COLUMNS)
    .unionByName(load("quality_rideshare").select(*QUALITY_COLUMNS))
)
display(quality.groupBy("source").sum("raw_rows", "clean_rows", "removed_rows"))
# COMMAND ----------
# Chart: line, month vs trips / mean_base_fare by service.
display(load("gold_monthly").orderBy("source_month", "service"))
# COMMAND ----------
# Chart: line, matched cohort differences in USD.
display(load("uc_fare_monthly").orderBy("source_month"))
# COMMAND ----------
# Chart: bar, model vs MAE.
display(load("model_metrics").where("split='test' AND service='ALL'").orderBy("mae"))
# COMMAND ----------
display(load("model_selection"))
# Chart: grouped bar, scenario vs predicted_base_fare.
display(load("model_scenarios").orderBy("scenario_id", "service"))
# COMMAND ----------
# Chart: grouped bar, service vs mean_daily_trips, filter zone/weekday.
display(load("uc_airport_weather").orderBy("zone_name", "weekday", "weather_group", "service"))
# COMMAND ----------
display(load("ai_prompt_metrics"))
display(load("ai_selected_review").select("zone_name", "pickup_date", "trips", "baseline", "change_pct", "ai_text"))
# COMMAND ----------
# MAGIC %md
# MAGIC ## Presentation figures
# MAGIC Slide 2 reads `gold_monthly`. Slides 11 and 13 build matched cohorts from the silver tables: month, pickup zone, dropoff borough, pickup hour and half-mile distance band, airports excluded at both ends, at least 30 trips per service.
# COMMAND ----------
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import pandas as pd

SERVICES = ["Yellow Taxi", "Uber", "Lyft"]
APPS = ["Uber", "Lyft"]
LABELS = {"Yellow Taxi": "Taxi", "Uber": "Uber", "Lyft": "Lyft"}
COLORS = {"Yellow Taxi": "#F2B705", "Uber": "#111111", "Lyft": "#E0119D"}
TEXT = "#1f1f1f"
MUTED = "#6b6b6b"
GRID = "#e6e6e6"
AIRPORT_ZONES = (1, 132, 138)
MIN_TRIPS = 30
MIN_COHORTS = 200
ZONE_ID = 79
ZONE_NAME = "East Village"

plt.rcParams.update({
    "font.size": 12,
    "axes.titlesize": 15,
    "axes.titleweight": "bold",
    "axes.titlelocation": "left",
    "axes.edgecolor": MUTED,
    "axes.labelcolor": TEXT,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "text.color": TEXT,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.dpi": 110,
})

def period_label(first, last):
    return f"{pd.to_datetime(first).min():%b %Y} to {pd.to_datetime(last).max():%b %Y}"

def style_axis(ax, axis="y"):
    ax.grid(axis=axis, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)

def draw_table(frame, title, widths, width=12, row_height=0.5):
    fig, ax = plt.subplots(figsize=(width, row_height * (len(frame) + 1) + 0.6))
    ax.axis("off")
    cells = ax.table(cellText=frame.values, colLabels=frame.columns, colWidths=widths, cellLoc="right", colLoc="right", bbox=[0, 0, 1, 1])
    cells.auto_set_font_size(False)
    for (row, col), cell in cells.get_celld().items():
        cell.set_fontsize(12)
        cell.set_edgecolor(GRID)
        cell.visible_edges = "B"
        if col == 0:
            cell.set_text_props(ha="left")
            cell._loc = "left"
        if row == 0:
            cell.set_text_props(fontweight="bold", color=TEXT)
            cell.set_edgecolor(MUTED)
    ax.set_title(title, pad=14)
    return fig
# COMMAND ----------
monthly = load("gold_monthly").select("service", "source_month", "trips", "mean_base_fare", "mean_distance").toPandas()
monthly["month"] = pd.to_datetime(monthly["source_month"])
monthly["trips"] = monthly["trips"].astype("int64")

def summarize(df):
    df = df.assign(
        fare_total=df["trips"] * df["mean_base_fare"],
        miles_total=df["trips"] * df["mean_distance"],
    )
    out = df.groupby("service")[["trips", "fare_total", "miles_total"]].sum()
    out["fare_per_trip"] = out["fare_total"] / out["trips"]
    out["miles_per_trip"] = out["miles_total"] / out["trips"]
    out["fare_per_mile"] = out["fare_total"] / out["miles_total"]
    out["share"] = out["trips"] / out["trips"].sum()
    return out.loc[SERVICES]

summary = summarize(monthly)
big_picture_period = period_label(monthly["month"], monthly["month"])
# COMMAND ----------
def plot_total_trips(summary, period):
    fig, ax = plt.subplots(figsize=(8, 5))
    millions = summary["trips"] / 1e6
    names = [LABELS[s] for s in summary.index]
    bars = ax.bar(names, millions, color=[COLORS[s] for s in summary.index], width=0.6, edgecolor="white", linewidth=2)
    for bar, value, share in zip(bars, millions, summary["share"]):
        ax.text(bar.get_x() + bar.get_width() / 2, value, f"{value:,.0f}M\n{share:.0%} of trips", ha="center", va="bottom", fontsize=11)
    ax.set_title(f"Completed trips by service, {period}")
    ax.set_ylabel("Trips (millions)")
    ax.set_ylim(0, millions.max() * 1.18)
    ax.yaxis.set_major_formatter(mticker.StrMethodFormatter("{x:,.0f}"))
    style_axis(ax)
    return fig

fig = plot_total_trips(summary, big_picture_period)
plt.show()
# COMMAND ----------
def plot_monthly_trips(monthly, period):
    fig, ax = plt.subplots(figsize=(11, 5))
    for service in SERVICES:
        rows = monthly[monthly["service"] == service].sort_values("month")
        ax.plot(rows["month"], rows["trips"] / 1e6, color=COLORS[service], linewidth=2, label=LABELS[service])
        last = rows.iloc[-1]
        ax.text(last["month"] + pd.Timedelta(days=25), last["trips"] / 1e6, LABELS[service], va="center", fontsize=11)
    ax.set_title(f"Completed trips per month by service, {period}")
    ax.set_ylabel("Trips per month (millions)")
    ax.set_xlabel("Month")
    ax.set_ylim(0, monthly["trips"].max() / 1e6 * 1.2)
    ax.legend(frameon=False, loc="upper left", ncol=3)
    style_axis(ax)
    return fig

fig = plot_monthly_trips(monthly, big_picture_period)
plt.show()
# COMMAND ----------
def plot_price_panels(summary, period):
    panels = [
        ("fare_per_trip", "Base fare per trip", "${:,.2f}"),
        ("miles_per_trip", "Miles per trip", "{:,.2f} mi"),
        ("fare_per_mile", "Base fare per mile", "${:,.2f}"),
    ]
    names = [LABELS[s] for s in summary.index]
    colors = [COLORS[s] for s in summary.index]
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.8))
    for ax, (column, label, fmt) in zip(axes, panels):
        values = summary[column]
        bars = ax.bar(names, values, color=colors, width=0.6, edgecolor="white", linewidth=2)
        for bar, value in zip(bars, values):
            ax.text(bar.get_x() + bar.get_width() / 2, value, fmt.format(value), ha="center", va="bottom", fontsize=11)
        ax.set_xlabel(label, fontsize=13, fontweight="bold", labelpad=10)
        ax.set_ylim(0, values.max() * 1.15)
        ax.set_yticks([])
        ax.spines["left"].set_visible(False)
        ax.tick_params(length=0)
    fig.tight_layout()
    fig.canvas.draw()
    top = max(ax.get_position().y1 for ax in axes)
    fig.text(0.01, top + 0.05, f"Mean base fare before tips, tolls and fees, weighted by trips, {period}", fontsize=15, fontweight="bold", va="bottom")
    return fig

fig = plot_price_panels(summary, big_picture_period)
plt.show()
# COMMAND ----------
KEY = ["source_month", "dropoff_borough", "pickup_hour", "distance_band"]

def zone_cohort_query(zone_id):
    trips = " UNION ALL ".join(
        f"""SELECT t.service, t.source_month, z.borough AS dropoff_borough, t.pickup_hour,
               FLOOR(t.distance_miles * 2) / 2 AS distance_band, t.base_fare
           FROM {table(name)} t JOIN {table("ref_zones")} z ON t.dropoff_zone = z.zone_id
           WHERE t.pickup_zone = {zone_id}
             AND t.dropoff_zone BETWEEN 1 AND 263
             AND t.dropoff_zone NOT IN {AIRPORT_ZONES}"""
        for name in ["silver_yellow", "silver_rideshare"]
    )
    return f"""
    WITH trips AS ({trips})
    SELECT source_month, dropoff_borough, pickup_hour, distance_band, service,
           COUNT(*) AS trips, AVG(base_fare) AS mean_fare
    FROM trips
    GROUP BY 1, 2, 3, 4, 5
    """

def flag_matched(cells):
    keys = cells.groupby(KEY).agg(services=("service", "nunique"), min_trips=("trips", "min")).reset_index()
    keys["shared"] = keys["services"] == len(SERVICES)
    keys["matched"] = keys["shared"] & (keys["min_trips"] >= MIN_TRIPS)
    return cells.merge(keys[KEY + ["shared", "matched"]], on=KEY)

zone_cells = flag_matched(spark.sql(zone_cohort_query(ZONE_ID)).toPandas())
zone_cells["trips"] = zone_cells["trips"].astype("int64")
zone_cells["month"] = pd.to_datetime(zone_cells["source_month"])
zone_matched = zone_cells[zone_cells["matched"]]
zone_period = period_label(zone_matched["month"], zone_matched["month"])
# COMMAND ----------
def plot_monthly_matched_fares(matched, zone_name, period):
    monthly = matched.groupby(["month", "service"])["mean_fare"].mean().reset_index()
    fig, ax = plt.subplots(figsize=(11, 5))
    for service in SERVICES:
        rows = monthly[monthly["service"] == service]
        ax.plot(rows["month"], rows["mean_fare"], color=COLORS[service], linewidth=2, label=LABELS[service])
        last = rows.iloc[-1]
        ax.text(last["month"] + pd.Timedelta(days=25), last["mean_fare"], LABELS[service], va="center", fontsize=11)
    ax.set_title(f"Mean base fare on matched trips from {zone_name} by month, {period}")
    ax.set_ylabel("Mean base fare")
    ax.set_xlabel("Month")
    ax.set_ylim(0, monthly["mean_fare"].max() * 1.2)
    ax.yaxis.set_major_formatter(mticker.StrMethodFormatter("${x:,.0f}"))
    ax.legend(frameon=False, loc="upper left", ncol=3)
    style_axis(ax)
    return fig

fig = plot_monthly_matched_fares(zone_matched, ZONE_NAME, zone_period)
plt.show()
# COMMAND ----------
def band_label(band):
    if band >= 4:
        return "4 mi and over"
    if band == 0:
        return "Under 0.5 mi"
    return f"{band:g} to {band + 0.5:g} mi"

def distance_table(matched):
    wide = matched.pivot_table(index=KEY, columns="service", values="mean_fare").reset_index()
    wide["band"] = wide["distance_band"].clip(upper=4)
    wide["uber_gap"] = wide["Uber"] - wide["Yellow Taxi"]
    wide["lyft_gap"] = wide["Lyft"] - wide["Yellow Taxi"]
    rows = wide.groupby("band").agg(
        cohorts=("uber_gap", "size"),
        uber_more=("uber_gap", lambda gap: (gap > 0).mean()),
        lyft_more=("lyft_gap", lambda gap: (gap > 0).mean()),
        uber_gap=("uber_gap", "mean"),
        lyft_gap=("lyft_gap", "mean"),
    ).reset_index()
    columns = [
        rows["band"].map(band_label),
        rows["cohorts"].map("{:,}".format),
        rows["uber_more"].map("{:.0%}".format),
        rows["uber_gap"].map("+${:,.2f}".format),
        rows["lyft_more"].map("{:.0%}".format),
        rows["lyft_gap"].map("+${:,.2f}".format),
    ]
    labels = ["Distance", "Cohorts", "Uber", "Avg gap", "Lyft", "Avg gap"]
    return pd.DataFrame(dict(enumerate(columns))).set_axis(labels, axis=1)

fig = draw_table(distance_table(zone_matched), f"Matched trips from {ZONE_NAME} by distance,\n{zone_period}", [0.24, 0.15, 0.12, 0.185, 0.12, 0.185], width=7.5, row_height=0.8)
plt.show()
# COMMAND ----------
def coverage_table(cells):
    steps = [
        ("All cohorts", cells),
        ("All three services present", cells[cells["shared"]]),
        (f"{MIN_TRIPS}+ trips for each service", cells[cells["matched"]]),
    ]
    totals = cells.groupby("service")["trips"].sum()
    cohort_total = cells[KEY].drop_duplicates().shape[0]
    rows = []
    for label, subset in steps:
        cohorts = subset[KEY].drop_duplicates().shape[0]
        trips = subset.groupby("service")["trips"].sum()
        row = {"Step": label, "Cohorts": f"{cohorts:,} ({cohorts / cohort_total:.0%})"}
        for service in SERVICES:
            row[f"{LABELS[service]} trips"] = f"{trips.get(service, 0) / 1e6:,.2f}M ({trips.get(service, 0) / totals[service]:.0%})"
        rows.append(row)
    return pd.DataFrame(rows)

fig = draw_table(coverage_table(zone_cells), f"Matching coverage for trips from {ZONE_NAME}, {zone_period}", [0.28, 0.18, 0.18, 0.18, 0.18])
plt.show()
# COMMAND ----------
def app_wins_query():
    trips = " UNION ALL ".join(
        f"""SELECT t.service, t.source_month, t.pickup_zone, z.borough AS dropoff_borough, t.pickup_hour,
               FLOOR(t.distance_miles * 2) / 2 AS distance_band, t.base_fare
           FROM {table(name)} t JOIN {table("ref_zones")} z ON t.dropoff_zone = z.zone_id
           WHERE t.pickup_zone BETWEEN 1 AND 263 AND t.dropoff_zone BETWEEN 1 AND 263
             AND t.pickup_zone NOT IN {AIRPORT_ZONES} AND t.dropoff_zone NOT IN {AIRPORT_ZONES}"""
        for name in ["silver_yellow", "silver_rideshare"]
    )
    return f"""
    WITH trips AS ({trips}),
    cohorts AS (
        SELECT source_month, pickup_zone, dropoff_borough, pickup_hour, distance_band,
               COUNT_IF(service = 'Yellow Taxi') AS taxi_n,
               COUNT_IF(service = 'Uber') AS uber_n,
               COUNT_IF(service = 'Lyft') AS lyft_n,
               AVG(CASE WHEN service = 'Yellow Taxi' THEN base_fare END) AS taxi_fare,
               AVG(CASE WHEN service = 'Uber' THEN base_fare END) AS uber_fare,
               AVG(CASE WHEN service = 'Lyft' THEN base_fare END) AS lyft_fare
        FROM trips
        GROUP BY 1, 2, 3, 4, 5
    )
    SELECT z.zone_name AS pickup_name, z.borough AS pickup_borough, c.dropoff_borough,
           COUNT(*) AS cohorts,
           COUNT_IF(c.uber_fare < c.taxi_fare) AS uber_cheaper,
           COUNT_IF(c.lyft_fare < c.taxi_fare) AS lyft_cheaper,
           MIN(c.source_month) AS first_month,
           MAX(c.source_month) AS last_month
    FROM cohorts c JOIN {table("ref_zones")} z ON c.pickup_zone = z.zone_id
    WHERE c.taxi_n >= {MIN_TRIPS} AND c.uber_n >= {MIN_TRIPS} AND c.lyft_n >= {MIN_TRIPS}
    GROUP BY 1, 2, 3
    """

wins = spark.sql(app_wins_query()).toPandas()
for column in ["cohorts", "uber_cheaper", "lyft_cheaper"]:
    wins[column] = wins[column].astype("int64")
wins_period = period_label(wins["first_month"], wins["last_month"])

def cheaper_shares(wins, by):
    out = wins.groupby(by)[["cohorts", "uber_cheaper", "lyft_cheaper"]].sum()
    out["Uber"] = out["uber_cheaper"] / out["cohorts"]
    out["Lyft"] = out["lyft_cheaper"] / out["cohorts"]
    return out[out["cohorts"] >= MIN_COHORTS]

def plot_cheaper_bars(shares, labels, title, height):
    fig, ax = plt.subplots(figsize=(10, height))
    positions = range(len(shares))
    bar = 0.38
    for offset, app in zip([-bar / 2, bar / 2], APPS):
        values = shares[app].values
        y = [p + offset for p in positions]
        ax.barh(y, values * 100, height=bar, color=COLORS[app], label=app)
        for yy, value in zip(y, values):
            ax.text(value * 100 + 1, yy, f"{value:.0%}", va="center", fontsize=10)
    ax.axvline(50, color=MUTED, linewidth=1, linestyle="--")
    ax.text(50.5, -0.75, "Half of cohorts", color=MUTED, fontsize=10, va="bottom")
    ax.set_yticks(list(positions))
    ax.set_yticklabels(labels)
    ax.invert_yaxis()
    ax.set_xlim(0, 100)
    ax.xaxis.set_major_formatter(mticker.PercentFormatter())
    ax.set_xlabel("Share of matched cohorts where the app is cheaper than the taxi")
    ax.set_title(title)
    ax.legend(frameon=False, loc="lower right")
    style_axis(ax, axis="x")
    return fig
# COMMAND ----------
by_route = cheaper_shares(wins, ["pickup_borough", "dropoff_borough"]).sort_values("Uber", ascending=False)
route_labels = [f"{pickup} to {dropoff}\n{n:,} cohorts" for (pickup, dropoff), n in zip(by_route.index, by_route["cohorts"])]
fig = plot_cheaper_bars(by_route, route_labels, f"Matched trips where the app is cheaper, by pickup and dropoff borough,\n{wins_period}", 6)
plt.show()
# COMMAND ----------
by_zone = cheaper_shares(wins, ["pickup_borough", "pickup_name"]).sort_values("Uber", ascending=False).head(12)
zone_labels = [f"{zone} ({borough})" for borough, zone in by_zone.index]
fig = plot_cheaper_bars(by_zone, zone_labels, "Pickup zones where the app is cheapest most often", 8)
plt.show()
# COMMAND ----------
# MAGIC %md
# MAGIC ## Final interpretation (complete after running)
# MAGIC - State the actual scope and cleaning counts from the outputs above.
# MAGIC - Use case A: give matched-fare differences, validation-selected model and held-out test errors.
# MAGIC - Use case B: give actual airport/zone service shares, wet/dry comparison and caveats.
# MAGIC - Explain whether prior-day weather improved model performance, and how AI output was checked.
# MAGIC - Include unsuccessful attempts, runtime limitations, and one practical recommendation per use case.
