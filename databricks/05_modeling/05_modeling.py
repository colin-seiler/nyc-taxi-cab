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
print('scikit-learn',sklearn.__version__)
pdf=load('gold_model_weather').toPandas() # bounded by stage 03 cap
pdf['pickup_date']=pd.to_datetime(pdf['pickup_date'])
pdf['month']=pdf.pickup_date.dt.month
cats=['service','pickup_zone','dropoff_zone','pickup_hour','pickup_weekday','month']
for c in cats: pdf[c]=pdf[c].astype(str)
# Temporal holdout: first 60% dates train, next 20% validation, last 20% test.
dates=sorted(pdf.pickup_date.unique()); assert len(dates)>=10
cut1,cut2=dates[int(len(dates)*.6)],dates[int(len(dates)*.8)]
train=pdf[pdf.pickup_date<cut1]; val=pdf[(pdf.pickup_date>=cut1)&(pdf.pickup_date<cut2)]; test=pdf[pdf.pickup_date>=cut2]
for frame in (train,val,test): assert set(frame.service)=={'Yellow Taxi','Uber','Lyft'}
print('split dates',cut1,cut2,'rows',len(train),len(val),len(test))
base=['distance_miles']; weather=['prev_temperature_c','prev_precipitation_mm']
def pipeline(est, nums):
    pre=ColumnTransformer([('num',make_pipeline(SimpleImputer(strategy='median'),StandardScaler()),nums),('cat',OneHotEncoder(handle_unknown='ignore'),cats)])
    return make_pipeline(pre,est)
models={
 'median_baseline':pipeline(DummyRegressor(strategy='median'),base),
 'ridge_no_weather':pipeline(Ridge(alpha=1,solver='lsqr'),base),
 'ridge_weather':pipeline(Ridge(alpha=1,solver='lsqr'),base+weather),
 'forest_no_weather':pipeline(RandomForestRegressor(n_estimators=60,max_depth=12,min_samples_leaf=10,max_samples=.7,n_jobs=2,random_state=42),base),
 'forest_weather':pipeline(RandomForestRegressor(n_estimators=60,max_depth=12,min_samples_leaf=10,max_samples=.7,n_jobs=2,random_state=42),base+weather),
 'forest_weather_deeper':pipeline(RandomForestRegressor(n_estimators=60,max_depth=18,min_samples_leaf=5,max_samples=.7,n_jobs=2,random_state=42),base+weather)}
metrics=[]; fitted={}
def evaluate(name,split,frame,pred):
    for svc in ['ALL','Yellow Taxi','Uber','Lyft']:
        mask=np.ones(len(frame),dtype=bool) if svc=='ALL' else frame.service.to_numpy()==svc
        actual=frame.base_fare.to_numpy()[mask]; p=pred[mask]
        metrics.append((name,split,svc,int(mask.sum()),float(mean_absolute_error(actual,p)),float(np.sqrt(mean_squared_error(actual,p))),float(r2_score(actual,p))))
for name,model in models.items():
    model.fit(train,train.base_fare); fitted[name]=model
    evaluate(name,'validation',val,np.maximum(0,model.predict(val)))
    print('trained',name)
best=min((r for r in metrics if r[1]=='validation' and r[2]=='ALL'),key=lambda r:r[4])[0]
# Evaluate all prespecified models on held-out test after selecting the winner on validation only.
for name,model in fitted.items(): evaluate(name,'test',test,np.maximum(0,model.predict(test)))
save(spark.createDataFrame(metrics,'model string, split string, service string, n long, mae double, rmse double, r2 double'),'model_metrics')
save(spark.createDataFrame([(best,str(cut1),str(cut2),len(train),len(val),len(test),sklearn.__version__)],'model string, validation_start string, test_start string, train_n long, validation_n long, test_n long, sklearn_version string'),'model_selection')
# Example matched inputs, not a booking quote: select 25 held-out scenarios and vary service only.
# Actual distance is used as a proxy for a supplied/planned route distance. Do not use actual trip duration or fare-derived features.
scenarios=test.sort_values(['pickup_date','pickup_hour','pickup_zone','dropoff_zone','distance_miles']).drop_duplicates(['pickup_zone','dropoff_zone','pickup_hour']).head(25).copy()
scenario_rows=[]
for i,(_,row) in enumerate(scenarios.iterrows(),1):
    q=pd.DataFrame([row.to_dict() for _ in range(3)]); q['service']=['Yellow Taxi','Uber','Lyft']
    pred=np.maximum(0,fitted[best].predict(q))
    for svc,price in zip(q.service,pred): scenario_rows.append((i,str(row.pickup_date.date()),int(row.pickup_zone),int(row.dropoff_zone),int(row.pickup_hour),float(row.distance_miles),svc,float(price),best))
save(spark.createDataFrame(scenario_rows,'scenario_id int, pickup_date string, pickup_zone long, dropoff_zone long, pickup_hour int, distance_miles double, service string, predicted_base_fare double, model string'),'model_scenarios')
# Persist model and exact version metadata in a UC volume (do not load untrusted joblib files).
joblib.dump(fitted[best],str(Path(volume)/'fare_model.joblib'))
display(load('model_metrics').orderBy('split','service','mae')); display(load('model_selection'))
