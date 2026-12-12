# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Bronze: Open-Meteo weather
# MAGIC
# MAGIC **The source.** Open-Meteo's historical weather API. It's free and needs no key, and it has hourly weather for any location back to 1940. I pull temperature, precipitation, snowfall, wind speed and wind gusts in °F, mph and inches, with all times in UTC.
# MAGIC
# MAGIC **How I load it.** One API call per stadium per NFL season (Sep 1 to Feb 20). That works out to about 720 calls and keeps the data well under the 1 GB limit. Each raw JSON response is saved as one row with the request URL and status code. Nothing gets parsed here.
# MAGIC
# MAGIC **What I could have done instead.** Parse the JSON right away and write a clean hourly table. That's one less step, but if my parsing had a bug, like getting the time zone wrong, the only fix would be calling the API again. Keeping the raw response means a fix is just a rerun of silver.
# MAGIC
# MAGIC **Why it runs after the silver stadium table.** I can't ask for weather until I know where each stadium is.

# COMMAND ----------

import datetime
import json
import time
import urllib.error
import urllib.parse
import urllib.request

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, DoubleType

CATALOG         = "nfl_weather"
TARGET_TABLE    = f"{CATALOG}.bronze.open_meteo_hourly_raw"
LOCATIONS_TABLE = f"{CATALOG}.silver.dim_stadium"          # built in the silver step
LANDING_DIR     = f"/Volumes/{CATALOG}/bronze/landing/open_meteo/hourly"   # fallback uploads land here

API_BASE    = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_VARS = ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m"]
ARCHIVE_LAG_DAYS = 7   # the archive trails real time by a few days; don't request dates it can't serve yet

RAW_SCHEMA = StructType([
    StructField("location_key",  StringType()),
    StructField("latitude",      DoubleType()),
    StructField("longitude",     DoubleType()),
    StructField("start_date",    StringType()),
    StructField("end_date",      StringType()),
    StructField("request_url",   StringType()),
    StructField("http_status",   IntegerType()),
    StructField("response_body", StringType()),
    StructField("fetched_at",    StringType()),
    StructField("fetched_by",    StringType()),
])

# COMMAND ----------

def build_url(lat, lon, start_date, end_date):
    params = {
        "latitude": f"{lat:.4f}", "longitude": f"{lon:.4f}",
        "start_date": start_date, "end_date": end_date,
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "GMT",
        "temperature_unit": "fahrenheit", "wind_speed_unit": "mph", "precipitation_unit": "inch",
    }
    return f"{API_BASE}?{urllib.parse.urlencode(params)}"


def fetch(location_key, lat, lon, start_date, end_date, fetched_by="databricks", retries=3):
    url = build_url(lat, lon, start_date, end_date)
    status, body = None, None
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=60) as resp:
                status, body = resp.status, resp.read().decode("utf-8")
            break
        except urllib.error.HTTPError as e:          # 4xx/5xx: keep the error body, it's evidence too
            status, body = e.code, e.read().decode("utf-8", errors="replace")
            if e.code == 429 and attempt < retries:  # rate limited → back off and retry
                time.sleep(30 * attempt)
                continue
            break
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:  # connection dropped / timed out: no server answer
            status, body = None, f"{type(e).__name__}: {e}"
            if attempt < retries:
                time.sleep(10 * attempt)
                continue
            break
    return {
        "location_key": location_key, "latitude": float(lat), "longitude": float(lon),
        "start_date": start_date, "end_date": end_date, "request_url": url,
        "http_status": status, "response_body": body,
        "fetched_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "fetched_by": fetched_by,
    }

# COMMAND ----------
# MAGIC %md
# MAGIC ## Connectivity test
# MAGIC One small request for Lambeau Field on Jan 20, 2008. If this fails, the workspace can't reach the API and the fallback at the bottom applies.

# COMMAND ----------

try:
    test = fetch("connectivity_test", 44.5013, -88.0622, "2008-01-20", "2008-01-20")
    print("HTTP", test["http_status"])
    print(json.loads(test["response_body"])["hourly"]["temperature_2m"][:6], "… °F")
    API_REACHABLE = test["http_status"] == 200
except Exception as e:
    print(f"WARNING: Open-Meteo not reachable from this workspace: {type(e).__name__}: {e}")
    API_REACHABLE = False

# COMMAND ----------
# MAGIC %md
# MAGIC ## Main load
# MAGIC Reads the silver stadium table and makes one request per stadium per season. Domes and international stadiums are skipped. Anything already loaded is skipped too, so a rerun only fetches what's missing.

# COMMAND ----------

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
    location_key STRING, latitude DOUBLE, longitude DOUBLE,
    start_date STRING, end_date STRING, request_url STRING,
    http_status INT, response_body STRING, fetched_at STRING, fetched_by STRING,
    _ingested_at TIMESTAMP, _source_system STRING
  )
  COMMENT 'Raw Open-Meteo archive API responses. One row per stadium x NFL-season request (Sep 1 to Feb 20). Parsed in silver.'
""")


def season_window(season):
    """NFL season window: Sep 1 to Feb 20 of the next year (covers week 1 through the Super Bowl)."""
    return datetime.date(season, 9, 1), datetime.date(season + 1, 2, 20)


def planned_requests():
    """Every (stadium, season) window we need, minus the ones already loaded with full coverage."""
    latest_ok = datetime.date.today() - datetime.timedelta(days=ARCHIVE_LAG_DAYS)
    locs = spark.table(LOCATIONS_TABLE).where("needs_weather").collect()
    done = {(r.location_key, r.start_date, r.end_date) for r in
            spark.table(TARGET_TABLE).where("http_status = 200").select("location_key", "start_date", "end_date").collect()}
    plan = []
    for loc in locs:
        for season in range(loc.first_weather_season, loc.last_weather_season + 1):
            start, end = season_window(season)
            end = min(end, latest_ok)            # current season: only up to what the archive can serve
            if start > end or (loc.stadium_id, start.isoformat(), end.isoformat()) in done:
                continue
            plan.append((loc.stadium_id, loc.latitude, loc.longitude, start.isoformat(), end.isoformat()))
    return plan


def append(rows):
    if not rows:
        return
    (spark.createDataFrame(rows, RAW_SCHEMA)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("open-meteo archive API"))
        .write.mode("append").saveAsTable(TARGET_TABLE))


if API_REACHABLE:
    plan = planned_requests()
    print(f"{len(plan)} requests to make")
    batch = []
    for i, (key, lat, lon, start, end) in enumerate(plan, 1):
        batch.append(fetch(key, lat, lon, start, end))
        time.sleep(1)                   # be polite to a free API
        if len(batch) == 20 or i == len(plan):
            append(batch)               # write in small batches so a failure doesn't lose everything
            print(f"  {i}/{len(plan)} written")
            batch = []
else:
    print("Skipped: API not reachable. Use the fallback below.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Fallback: responses fetched on a laptop
# MAGIC Only needed if the connectivity test fails.
# MAGIC 1. Export the stadium list to CSV with the query below.
# MAGIC 2. Run the fetch script in the scripts folder on a laptop.
# MAGIC 3. Upload the .jsonl files to the open meteo folder in the landing volume.
# MAGIC 4. Run the cell below. It writes to the same bronze table with the same columns.

# COMMAND ----------

# Step 1 helper: the CSV the local script needs.
# display(spark.sql(f"SELECT stadium_id, latitude, longitude, first_weather_season, last_weather_season FROM {LOCATIONS_TABLE} WHERE needs_weather"))

# COMMAND ----------

if not API_REACHABLE:
    uploaded = spark.read.schema(RAW_SCHEMA).json(LANDING_DIR)
    existing = spark.table(TARGET_TABLE).select("location_key", "start_date", "end_date")
    new_rows = uploaded.join(existing, ["location_key", "start_date", "end_date"], "left_anti")
    (new_rows
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("open-meteo archive API (fetched locally, uploaded to volume)"))
        .write.mode("append").saveAsTable(TARGET_TABLE))
    print(f"Appended {new_rows.count()} uploaded responses")

# COMMAND ----------

display(spark.sql(f"""
  SELECT fetched_by, http_status, COUNT(*) AS requests,
         COUNT(DISTINCT location_key) AS stadiums,
         MIN(start_date) AS first_window, MAX(end_date) AS last_window
  FROM {TARGET_TABLE}
  GROUP BY fetched_by, http_status
"""))
