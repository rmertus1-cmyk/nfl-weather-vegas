# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze: nflverse games
# MAGIC
# MAGIC **The source.** The games file from nflverse, hosted on GitHub. One row per game since 1999 with teams, scores, kickoff date and time (in Eastern), stadium, whether it was a neutral site, and the closing spread and over/under.
# MAGIC
# MAGIC **How I load it.** The notebook downloads the file into the landing volume. The file name gets the date and a hash of the contents, so if nothing changed it doesn't save a second copy. Auto Loader then picks up any new file and appends it to the bronze table.
# MAGIC
# MAGIC **What I could have done instead.** Read the CSV with spark.read and overwrite the table every run. That's simpler and never creates duplicates, but it throws away history. If nflverse fixes a score or a line, the old value is gone. Keeping every snapshot means I can see what changed. The cost is duplicate rows across snapshots, which I clean up in silver by keeping the newest copy of each game.
# MAGIC
# MAGIC **What I found in the file (Dec 8).** 7,548 games from 1999 to 2026, 46 columns, 67 stadium IDs, 103 neutral-site games and 64 games with no over/under. It also has scheduled games that haven't been played yet (no score), and some games have a blank roof value.

# COMMAND ----------

import datetime
import hashlib
import os
import urllib.request

from pyspark.sql import functions as F

CATALOG        = "nfl_weather"
SOURCE_URL     = "https://github.com/nflverse/nfldata/raw/master/data/games.csv"
LANDING_DIR    = f"/Volumes/{CATALOG}/bronze/landing/nflverse/games"
CHECKPOINT_DIR = f"/Volumes/{CATALOG}/bronze/checkpoints/nflverse_games_raw"
TARGET_TABLE   = f"{CATALOG}.bronze.nflverse_games_raw"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 1: save a snapshot
# MAGIC If GitHub is blocked, download games.csv by hand and upload it to the nflverse games folder in the landing volume. Step 2 works the same either way.

# COMMAND ----------

def land_snapshot():
    req = urllib.request.Request(SOURCE_URL, headers={"User-Agent": "umd-mim-course-project"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        body = resp.read()

    digest = hashlib.sha256(body).hexdigest()[:12]
    existing = os.listdir(LANDING_DIR) if os.path.exists(LANDING_DIR) else []
    if any(digest in name for name in existing):
        print(f"Unchanged since last snapshot (sha {digest}); nothing landed.")
        return

    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = f"{LANDING_DIR}/games_{stamp}_{digest}.csv"
    with open(dest, "wb") as f:
        f.write(body)
    print(f"Landed {len(body):,} bytes → {dest}")

try:
    land_snapshot()
except Exception as e:
    print(f"WARNING: download failed ({type(e).__name__}: {e}).")
    print(f"Fallback: upload games.csv manually into {LANDING_DIR}/ and re-run from Step 2.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Step 2: Auto Loader into bronze
# MAGIC - Every column comes in as text. I convert types in silver, where a bad value gets flagged instead of quietly turning into a blank.
# MAGIC - Anything that doesn't fit the expected columns is kept in a rescued data column instead of being dropped.
# MAGIC - Each row gets the file it came from and the time it was loaded.

# COMMAND ----------

raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", f"{CHECKPOINT_DIR}/_schema")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("rescuedDataColumn", "_rescued_data")
    .option("header", "true")
    .load(LANDING_DIR)
    .select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
        F.current_timestamp().alias("_ingested_at"),
        F.lit("nflverse/nfldata games.csv").alias("_source_system"),
    )
)

query = (
    raw.writeStream
    .option("checkpointLocation", CHECKPOINT_DIR)
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)
query.awaitTermination()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Check: rows per snapshot

# COMMAND ----------

display(spark.sql(f"""
  SELECT _source_file,
         COUNT(*)                         AS row_count,
         COUNT(DISTINCT game_id)          AS distinct_games,
         MIN(season)                      AS first_season,
         MAX(season)                      AS last_season,
         SUM(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows
  FROM {TARGET_TABLE}
  GROUP BY _source_file
  ORDER BY _source_file
"""))
