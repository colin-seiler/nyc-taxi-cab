"""Download TLC files and weather reference on a local PC; upload to the raw_tlc volume."""
import argparse
import csv
import json
from datetime import date, datetime, timezone
from pathlib import Path

import requests

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/"
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
# Daily weather at one Central Park point. Starts the day before Feb 2019 so the first trip day has previous-day weather.
WEATHER_PARAMS = {
    "latitude": 40.7812,
    "longitude": -73.9665,
    "start_date": "2019-01-31",
    "end_date": "2025-12-31",
    "daily": "temperature_2m_mean,precipitation_sum",
    "timezone": "America/New_York",
}


def download(url, path):
    """Download url to path unless the file already exists. Parquet files are checked before they are kept."""
    if path.exists() and path.stat().st_size > 8:
        return
    tmp = path.with_suffix(".part")
    try:
        with requests.get(url, stream=True, timeout=(20, 180)) as response:
            response.raise_for_status()
            with tmp.open("wb") as f:
                for block in response.iter_content(2**20):
                    f.write(block)
        if path.suffix == ".parquet":
            # A complete Parquet file starts and ends with the magic bytes PAR1.
            with tmp.open("rb") as f:
                assert f.read(4) == b"PAR1"
                f.seek(-4, 2)
                assert f.read(4) == b"PAR1"
        tmp.replace(path)
    finally:
        if tmp.exists():
            tmp.unlink()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2025-01")
    parser.add_argument("--end", default="2025-03")
    parser.add_argument("--out", default="phase3_inputs")
    parser.add_argument("--reference-only", action="store_true")
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Reference files, always downloaded: the TLC zone lookup and daily weather.
    download(TLC_BASE_URL + "misc/taxi_zone_lookup.csv", out_dir / "taxi_zone_lookup.csv")

    response = requests.get(WEATHER_URL, params=WEATHER_PARAMS, timeout=120)
    response.raise_for_status()
    data = response.json()
    daily = data["daily"]
    with (out_dir / "nyc_weather_daily.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["date", "temperature_mean_c", "precipitation_mm"])
        writer.writerows(zip(daily["time"], daily["temperature_2m_mean"], daily["precipitation_sum"]))

    # Keep the request URL and API metadata for citing the source.
    metadata = {
        "source_url": response.url,
        "retrieved_utc": datetime.now(timezone.utc).isoformat(),
        "metadata": {key: value for key, value in data.items() if key != "daily"},
    }
    (out_dir / "weather_metadata.json").write_text(json.dumps(metadata, indent=2))

    # Trip files: one yellow and one HVFHV file per month in the requested range.
    if not args.reference_only:
        month = date.fromisoformat(args.start + "-01")
        last_month = date.fromisoformat(args.end + "-01")
        assert date(2019, 2, 1) <= month <= last_month <= date(2025, 12, 1)
        while month <= last_month:
            for prefix in ["yellow_tripdata", "fhvhv_tripdata"]:
                name = f"{prefix}_{month:%Y-%m}.parquet"
                print(name, flush=True)
                download(TLC_BASE_URL + "trip-data/" + name, out_dir / name)
            month = date(month.year + (month.month == 12), month.month % 12 + 1, 1)  # first day of next month

    print("Upload CSVs and requested Parquet files to your UC raw_tlc volume. Keep weather_metadata.json as documentation.")


if __name__ == "__main__":
    main()
