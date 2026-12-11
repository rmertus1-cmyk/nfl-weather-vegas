# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — nflverse games (hosted file → Auto Loader)
# MAGIC
# MAGIC **Source:** nflverse `games.csv` (Lee Sharpe's games file), hosted on GitHub. One row per NFL game since 1999:
# MAGIC teams, scores, kickoff date and time (Eastern), stadium, home/neutral flag, and closing Vegas lines (`spread_line`, `total_line`).
# MAGIC
# MAGIC **Method:** two steps.
# MAGIC 1. Download a snapshot of the file into the landing volume. The file name includes the date and a content hash, so an unchanged file is never landed twice.
# MAGIC 2. **Auto Loader** (`cloudFiles`) streams new files from the landing folder into `bronze.nflverse_games_raw` with `trigger(availableNow=True)`: process what's new, then stop.
# MAGIC
# MAGIC **Alternative considered:** a plain `spark.read.csv` that overwrites the table on every run.
# MAGIC **Tradeoff:** overwrite is simpler and never duplicates, but it throws away history. If nflverse corrects a score or a line, the old value is gone and nothing can show what changed.
# MAGIC Auto Loader keeps every snapshot (append-only, with `_source_file` on every row) and only processes files it hasn't seen (the checkpoint tracks that). The cost is duplicates across snapshots, which silver resolves by keeping the latest snapshot per `game_id`.
# MAGIC
# MAGIC **Docs followed:** [Auto Loader](https://docs.databricks.com/aws/en/ingestion/auto-loader/) · [Streaming on serverless compute](https://docs.databricks.com/aws/en/compute/serverless/streaming) (serverless supports only `availableNow` triggers, hence the batch-style stream) · [Ingestion overview](https://docs.databricks.com/aws/en/ingestion/)
# MAGIC
# MAGIC **Checked against the real file (Dec 8):** 7,548 rows, seasons 1999–2026, 46 columns, 67 distinct `stadium_id`s, 103 neutral-site games, 64 games with no `total_line`.
# MAGIC The file also includes **scheduled games that haven't been played yet** (blank scores), and `roof` has a blank value as well as `dome` / `closed` / `open` / `outdoors`. Silver has to handle all of these.
# MAGIC
# MAGIC > ✏️ TODO (Rab): rewrite this in your own words and add evidence, e.g. row counts per snapshot, or a game whose line changed between snapshots if you find one.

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
# MAGIC ## Step 1 — Land a snapshot
# MAGIC If Free Edition blocks GitHub, this cell prints a fallback: download `games.csv` on your laptop and upload it into
# MAGIC `/Volumes/nfl_weather/bronze/landing/nflverse/games/` with **Catalog → volume → Upload**. Step 2 works the same either way.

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
    print(f"⚠️ Download failed ({type(e).__name__}: {e}).")
    print(f"Fallback: upload games.csv manually into {LANDING_DIR}/ and re-run from Step 2.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Auto Loader into bronze
# MAGIC - `inferColumnTypes = false`: every column lands as a **string**. Bronze stays close to the source; typing happens in silver, where bad values can be caught and quarantined instead of silently becoming null.
# MAGIC - `_rescued_data` catches values that don't fit the schema (e.g. extra columns in a malformed row) instead of dropping them.
# MAGIC - Metadata columns record where every row came from and when.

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
# MAGIC ## Quick look (good screenshot material for the paper)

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
