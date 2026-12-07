# Databricks notebook source
# MSG events, step 1: Databricks requests each event source and saves the response unedited to the volume.
import re
import requests


def widget(name, default):
    dbutils.widgets.text(name, str(default))
    return dbutils.widgets.get(name).strip()


catalog = widget("catalog", spark.sql("SELECT current_catalog()").first()[0])
schema = widget("schema", "taxi_phase3")
assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) for name in (catalog, schema)), \
    "Use simple catalog/schema names"

volume = f"/Volumes/{catalog}/{schema}/raw_tlc"
events_dir = f"{volume}/events"

# Wikipedia refuses requests without a descriptive User-Agent. Generic project name, no personal details.
USER_AGENT = "nyc-taxi-msg-events/0.1 (university course project)"

# The setlist.fm API key lives in a Databricks secret scope, never in this notebook or git.
SECRET_SCOPE = "msg_events"
SECRET_NAME = "setlistfm_api_key"


def setlist_key():
    try:
        return dbutils.secrets.get(SECRET_SCOPE, SECRET_NAME)
    except Exception:
        return None

# COMMAND ----------

# 1.0 Connectivity check: one request per host. Done when all four print 200.

CHECK_URLS = {
    "basketball-reference.com": "https://www.basketball-reference.com/teams/NYK/2020_games.html",
    "api-web.nhle.com": "https://api-web.nhle.com/v1/club-schedule-season/NYR/20232024",
    "en.wikipedia.org": "https://en.wikipedia.org/wiki/List_of_UFC_events",
    "api.setlist.fm": "https://api.setlist.fm/rest/1.0/venue/23d63cc7/setlists?p=1",
}

key = setlist_key()
for host, url in CHECK_URLS.items():
    headers = {"User-Agent": USER_AGENT}
    if host == "api.setlist.fm":
        headers["Accept"] = "application/json"
        if key:
            headers["x-api-key"] = key
    try:
        status = requests.get(url, headers=headers, timeout=30).status_code
    except requests.RequestException as error:
        status = f"no connection ({type(error).__name__})"
    print(f"{host:26} {status}")

if key is None:
    print("No setlist.fm key in the secret scope yet: a 403 from api.setlist.fm still means the host is reachable.")

# COMMAND ----------

# Shared pull helpers
# Each response is written byte for byte as events/<source>/<name>_pulled_<date>.<ext>.
# A name already on the volume is not requested again, so reruns cost no requests.
# Set the repull widget to "yes" to take a fresh snapshot; Bronze reads the newest file per name.

import json
import os
import time
from datetime import date

pull_date = date.today().isoformat()
repull = widget("repull", "no") == "yes"


def existing_snapshot(source, name):
    folder = f"{events_dir}/{source}"
    if not os.path.isdir(folder):
        return None
    matches = sorted(f for f in os.listdir(folder) if f.startswith(f"{name}_pulled_"))
    return f"{folder}/{matches[-1]}" if matches else None


def fetch(url, headers, pause):
    response = requests.get(url, headers={"User-Agent": USER_AGENT, **headers}, timeout=60)
    time.sleep(pause)  # every site here limits request rates
    response.raise_for_status()
    return response.content


def pull(source, name, url, ext, headers=None, pause=1.0):
    snapshot = existing_snapshot(source, name)
    if snapshot and not repull:
        return snapshot
    os.makedirs(f"{events_dir}/{source}", exist_ok=True)
    path = f"{events_dir}/{source}/{name}_pulled_{pull_date}.{ext}"
    content = fetch(url, headers or {}, pause)
    with open(path, "wb") as f:
        f.write(content)
    return path


def read_text(path):
    with open(path, encoding="utf-8") as f:
        return f.read()

# COMMAND ----------

# 1.1 Knicks home games (basketball-reference)

knicks_files = [
    pull("knicks", f"{year}_games", f"https://www.basketball-reference.com/teams/NYK/{year}_games.html", "html", pause=6)
    for year in range(2019, 2027)
]
for path in knicks_files:
    html = read_text(path)
    assert 'id="games"' in html, f"No schedule table in {path}"
    print(path, "| playoffs table" if 'id="games_playoffs"' in html else "| no playoffs")
assert len(knicks_files) == 8

# COMMAND ----------

# 1.2 Rangers home games (NHL API)

rangers_files = [
    pull("rangers", f"{year - 1}{year}", f"https://api-web.nhle.com/v1/club-schedule-season/NYR/{year - 1}{year}", "json")
    for year in range(2019, 2027)
]
for path in rangers_files:
    with open(path) as f:
        print(path, "|", len(json.load(f)["games"]), "games")
assert len(rangers_files) == 8

# COMMAND ----------

# 1.3 Big East tournament and 1.4 NCAA tournament

WIKI = "https://en.wikipedia.org/wiki/"
big_east_files = [
    pull("big_east", str(year), f"{WIKI}{year}_Big_East_men%27s_basketball_tournament", "html")
    for year in range(2019, 2026)
]
ncaa_files = [
    pull("ncaa", str(year), f"{WIKI}{year}_NCAA_Division_I_men%27s_basketball_tournament", "html")
    for year in range(2019, 2026)
]
for path in big_east_files + ncaa_files:
    print(path, "|", read_text(path).count("Madison Square Garden"), "mentions of Madison Square Garden")
assert len(big_east_files) == 7 and len(ncaa_files) == 7

# COMMAND ----------

# 1.6 UFC events - Wikipedia list of all events, with Date and Venue columns

ufc_file = pull("ufc", "list_of_ufc_events", f"{WIKI}List_of_UFC_events", "html")
print(ufc_file, "|", read_text(ufc_file).count("Madison Square Garden"), "mentions of Madison Square Garden")

# COMMAND ----------

# 1.5 Concerts setlist.fm API

key = setlist_key()
assert key, "Put the setlist.fm key in the msg_events secret scope first"
SETLIST_HEADERS = {"x-api-key": key, "Accept": "application/json"}
EARLIEST = "2019-02-01"


def iso_day(event_date):
    day, month, year = event_date.split("-")  # setlist.fm dates are dd-MM-yyyy
    return f"{year}-{month}-{day}"


concert_files = []
previous_oldest = "9999-12-31"
page = 1
while True:
    path = pull(
        "concerts", f"page_{page:04d}",
        f"https://api.setlist.fm/rest/1.0/venue/23d63cc7/setlists?p={page}", "json",
        SETLIST_HEADERS, pause=1,
    )
    concert_files.append(path)
    with open(path) as f:
        data = json.load(f)
    days = [iso_day(s["eventDate"]) for s in data.get("setlist", [])]
    if not days:
        break
    newest, oldest = max(days), min(days)
    # The stop rule only works if pages run newest to oldest.
    assert newest <= previous_oldest, f"Page {page} is out of date order"
    print(path, "|", oldest, "to", newest)
    if newest < EARLIEST or page * data["itemsPerPage"] >= data["total"]:
        break
    previous_oldest = oldest
    page += 1

assert oldest < EARLIEST, "Pull stopped before reaching Feb 1, 2019"
print(len(concert_files), "pages of", data["total"], "setlists in total at the venue")
