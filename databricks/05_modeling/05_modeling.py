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

import numpy as np, pandas as pd, sklearn, joblib
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.dummy import DummyRegressor
from sklearn.linear_model import Ridge
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.base import clone
from pathlib import Path

print("scikit-learn", sklearn.__version__)

# COMMAND ----------

# Load the sample and split it by time

sample = load("gold_model_weather").toPandas()  # bounded by the stage 03 cap
sample["pickup_date"] = pd.to_datetime(sample["pickup_date"])
sample["month"] = sample.pickup_date.dt.month

# One-hot encoded features. Stored as text so zone ids and hours are treated as labels, not quantities.
CATEGORICAL_FEATURES = ["service", "pickup_zone", "dropoff_zone", "pickup_hour", "pickup_weekday", "month"]
for column in CATEGORICAL_FEATURES:
    sample[column] = sample[column].astype(str)

# Temporal holdout: first 60% dates train, next 20% validation, last 20% test.
dates = sorted(sample.pickup_date.unique())
assert len(dates) >= 10
validation_start = dates[int(len(dates) * 0.6)]
test_start = dates[int(len(dates) * 0.8)]
train = sample[sample.pickup_date < validation_start]
validation = sample[(sample.pickup_date >= validation_start) & (sample.pickup_date < test_start)]
test = sample[sample.pickup_date >= test_start]
for split in (train, validation, test):
    assert set(split.service) == {"Yellow Taxi", "Uber", "Lyft"}
print("split dates", validation_start, test_start, "rows", len(train), len(validation), len(test))

# COMMAND ----------

# Models

BASE_FEATURES = ["distance_miles"]
WEATHER_FEATURES = ["prev_temperature_c", "prev_precipitation_mm"]


def pipeline(estimator, numeric_features):
    """Median-impute and scale the numeric features, one-hot the categorical ones, then fit the estimator."""
    preprocess = ColumnTransformer([
        ("num", make_pipeline(SimpleImputer(strategy="median"), StandardScaler()), numeric_features),
        ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL_FEATURES),
    ])
    return make_pipeline(preprocess, estimator)


models = {
    "median_baseline": pipeline(DummyRegressor(strategy="median"), BASE_FEATURES),
    "ridge_no_weather": pipeline(Ridge(alpha=1, solver="lsqr"), BASE_FEATURES),
    "ridge_weather": pipeline(Ridge(alpha=1, solver="lsqr"), BASE_FEATURES + WEATHER_FEATURES),
    "forest_no_weather": pipeline(
        RandomForestRegressor(n_estimators=60, max_depth=12, min_samples_leaf=10, max_samples=0.7,
                              n_jobs=2, random_state=42),
        BASE_FEATURES,
    ),
    "forest_weather": pipeline(
        RandomForestRegressor(n_estimators=60, max_depth=12, min_samples_leaf=10, max_samples=0.7,
                              n_jobs=2, random_state=42),
        BASE_FEATURES + WEATHER_FEATURES,
    ),
    "forest_weather_deeper": pipeline(
        RandomForestRegressor(n_estimators=60, max_depth=18, min_samples_leaf=5, max_samples=0.7,
                              n_jobs=2, random_state=42),
        BASE_FEATURES + WEATHER_FEATURES,
    ),
}

# COMMAND ----------

# Train, select on validation, report on test

metrics = []  # rows of (model, split, service, n, mae, rmse, r2)
fitted = {}


def evaluate(model_name, split_name, frame, predictions):
    """Append MAE, RMSE and R² for all rows and for each service to `metrics`."""
    for service in ["ALL", "Yellow Taxi", "Uber", "Lyft"]:
        mask = np.ones(len(frame), dtype=bool) if service == "ALL" else frame.service.to_numpy() == service
        actual = frame.base_fare.to_numpy()[mask]
        predicted = predictions[mask]
        metrics.append((
            model_name,
            split_name,
            service,
            int(mask.sum()),
            float(mean_absolute_error(actual, predicted)),
            float(np.sqrt(mean_squared_error(actual, predicted))),
            float(r2_score(actual, predicted)),
        ))


# Negative fare predictions are clipped to $0.
for name, model in models.items():
    model.fit(train, train.base_fare)
    fitted[name] = model
    evaluate(name, "validation", validation, np.maximum(0, model.predict(validation)))
    print("trained", name)

# Winner: lowest validation MAE across all services.
validation_all = [row for row in metrics if row[1] == "validation" and row[2] == "ALL"]
best_model = min(validation_all, key=lambda row: row[4])[0]  # row[4] is MAE

# Evaluate all prespecified models on held-out test after selecting the winner on validation only.
for name, model in fitted.items():
    evaluate(name, "test", test, np.maximum(0, model.predict(test)))

METRICS_SCHEMA = "model string, split string, service string, n long, mae double, rmse double, r2 double"
SELECTION_SCHEMA = (
    "model string, validation_start string, test_start string, "
    "train_n long, validation_n long, test_n long, sklearn_version string"
)
save(spark.createDataFrame(metrics, METRICS_SCHEMA), "model_metrics")
selection = [(best_model, str(validation_start), str(test_start),
              len(train), len(validation), len(test), sklearn.__version__)]
save(spark.createDataFrame(selection, SELECTION_SCHEMA), "model_selection")

# COMMAND ----------

# Scenarios: the same trip priced as each service

# Example matched inputs, not a booking quote: select 25 held-out scenarios and vary service only.
# Actual distance is used as a proxy for a supplied/planned route distance. Do not use actual trip duration or fare-derived features.
scenarios = (
    test.sort_values(["pickup_date", "pickup_hour", "pickup_zone", "dropoff_zone", "distance_miles"])
    .drop_duplicates(["pickup_zone", "dropoff_zone", "pickup_hour"])
    .head(25)
    .copy()
)
scenario_rows = []
for scenario_id, (_, trip) in enumerate(scenarios.iterrows(), 1):
    # Three copies of the trip that differ only in service.
    same_trip = pd.DataFrame([trip.to_dict() for _ in range(3)])
    same_trip["service"] = ["Yellow Taxi", "Uber", "Lyft"]
    predicted_fares = np.maximum(0, fitted[best_model].predict(same_trip))
    for service, fare in zip(same_trip.service, predicted_fares):
        scenario_rows.append((
            scenario_id,
            str(trip.pickup_date.date()),
            int(trip.pickup_zone),
            int(trip.dropoff_zone),
            int(trip.pickup_hour),
            float(trip.distance_miles),
            service,
            float(fare),
            best_model,
        ))
SCENARIO_SCHEMA = (
    "scenario_id int, pickup_date string, pickup_zone long, dropoff_zone long, pickup_hour int, "
    "distance_miles double, service string, predicted_base_fare double, model string"
)
save(spark.createDataFrame(scenario_rows, SCENARIO_SCHEMA), "model_scenarios")

# Persist model and exact version metadata in a UC volume (do not load untrusted joblib files).
joblib.dump(fitted[best_model], str(Path(volume) / "fare_model.joblib"))
display(load("model_metrics").orderBy("split", "service", "mae"))
display(load("model_selection"))
