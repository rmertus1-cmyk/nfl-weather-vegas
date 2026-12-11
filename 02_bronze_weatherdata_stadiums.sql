-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 · Bronze — stadium coordinates (static file → COPY INTO)
-- MAGIC
-- MAGIC **Source:** `stadium_coordinates.csv` from the **WeatherData** project on GitHub (`ThompsonJamesBliss/WeatherData`), built for NFL games from 2000 to 2020.
-- MAGIC 59 rows: stadium name, home team code, roof type (Indoor / Outdoor / Retractable), latitude, longitude, and the field's compass orientation (`StadiumAzimuthAngle`).
-- MAGIC It includes closed stadiums (Georgia Dome, Texas Stadium, Veterans Stadium…) and international venues (Wembley, Twickenham, Estadio Azteca).
-- MAGIC
-- MAGIC **Why this file and not Kaggle:** the first choice was `nfl_stadiums.csv` from Kaggle's *NFL scores and betting data*. The version downloaded on Dec 9 has 31 stadiums,
-- MAGIC **no latitude/longitude**, and only the stadiums in use around 2019. Without coordinates the weather API can't be called, and without the closed stadiums about a third of the games since 1999 couldn't be matched. This file has both.
-- MAGIC
-- MAGIC **Method:** download the file once by hand, upload it into `/Volumes/nfl_weather/bronze/landing/weatherdata/stadiums/`, then load it with SQL `COPY INTO`.
-- MAGIC
-- MAGIC **Alternative considered:** Auto Loader, as used for the games file.
-- MAGIC **Tradeoff:** Auto Loader is built for a steady stream of new files and needs a checkpoint to manage. This file is reference data that hasn't changed in years. `COPY INTO` is a single idempotent SQL statement (it remembers which files it already loaded and skips them), with no stream and no checkpoint folder. The cost: it's batch-only, and at thousands of files Auto Loader's file discovery scales better.
-- MAGIC
-- MAGIC **Known gaps to handle in silver (checked against nflverse on Dec 9):** the same stadium appears twice when two teams share it (Giants Stadium, MetLife, SoFi), names are the ones in use around 2020 (Heinz Field, not Acrisure Stadium), the Metrodome is missing, and international venues added after 2020 (Germany, Brazil, Spain, Ireland) aren't there. nflverse has 112 distinct stadium id/name pairs against this file's 59 rows, so silver needs a crosswalk.
-- MAGIC
-- MAGIC **Docs followed:** [COPY INTO](https://docs.databricks.com/aws/en/sql/language-manual/delta-copy-into) · [Ingestion overview](https://docs.databricks.com/aws/en/ingestion/)
-- MAGIC
-- MAGIC > ✏️ TODO (Rab): rewrite in your own words; screenshot the queries at the bottom as evidence.

-- COMMAND ----------

-- Schemaless table: COPY INTO with mergeSchema creates the columns from the file header on the first load.
CREATE TABLE IF NOT EXISTS nfl_weather.bronze.weatherdata_stadiums_raw
COMMENT 'Raw WeatherData stadium_coordinates.csv. All columns are strings. One row per stadium x home team per loaded file.';

-- COMMAND ----------

COPY INTO nfl_weather.bronze.weatherdata_stadiums_raw
FROM (
  SELECT
    *,
    _metadata.file_path              AS _source_file,
    _metadata.file_modification_time AS _source_file_modified_at,
    current_timestamp()              AS _ingested_at,
    'github: ThompsonJamesBliss/WeatherData data/stadium_coordinates.csv' AS _source_system
  FROM '/Volumes/nfl_weather/bronze/landing/weatherdata/stadiums/'
)
FILEFORMAT = CSV
FORMAT_OPTIONS (
  'header'      = 'true',
  'inferSchema' = 'false',   -- keep everything as strings in bronze
  'mode'        = 'PERMISSIVE'
)
COPY_OPTIONS ('mergeSchema' = 'true');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Quick look: profile the defects before deciding how silver handles them

-- COMMAND ----------

SELECT
  COUNT(*)                           AS row_count,
  COUNT(DISTINCT StadiumName)        AS distinct_stadium_names,
  COUNT(*) - COUNT(DISTINCT StadiumName) AS shared_stadium_rows,
  SUM(CASE WHEN Latitude IS NULL OR Longitude IS NULL THEN 1 ELSE 0 END) AS missing_coordinates
FROM nfl_weather.bronze.weatherdata_stadiums_raw;

-- COMMAND ----------

SELECT RoofType, COUNT(*) AS stadiums
FROM nfl_weather.bronze.weatherdata_stadiums_raw
GROUP BY RoofType;

-- COMMAND ----------

SELECT StadiumName, HomeTeam, RoofType, Latitude, Longitude, StadiumAzimuthAngle
FROM nfl_weather.bronze.weatherdata_stadiums_raw
ORDER BY StadiumName;
