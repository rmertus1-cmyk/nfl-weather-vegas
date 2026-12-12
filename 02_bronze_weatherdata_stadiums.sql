-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 Bronze: stadium coordinates
-- MAGIC
-- MAGIC **The source.** The stadium coordinates file from the WeatherData project on GitHub, built for NFL games from 2000 to 2020. 59 rows with stadium name, home team, roof type, latitude, longitude and which way the field faces. It includes stadiums that have closed (Georgia Dome, Texas Stadium, Veterans Stadium) and international ones (Wembley, Twickenham, Estadio Azteca).
-- MAGIC
-- MAGIC **Why not Kaggle.** My first pick was the stadium file in Kaggle's NFL scores and betting data. The version I downloaded on Dec 9 had 31 stadiums and no coordinates. Without coordinates I can't ask for weather, and without the closed stadiums about a third of the games since 1999 wouldn't match anything.
-- MAGIC
-- MAGIC **How I load it.** I downloaded it once, uploaded it to the landing volume and loaded it with COPY INTO.
-- MAGIC
-- MAGIC **What I could have done instead.** Auto Loader, like the games file. Auto Loader is built for a steady flow of new files and needs a checkpoint. This file hasn't changed in years, so one SQL statement that remembers which files it already loaded is enough. The downside is it only runs as a batch, and with thousands of files Auto Loader would scale better.
-- MAGIC
-- MAGIC **Gaps I found (checked against nflverse on Dec 9).** Stadiums shared by two teams show up twice (Giants Stadium, MetLife, SoFi). Names are from around 2020 (Heinz Field, not Acrisure Stadium). The Metrodome is missing, and international games after 2020 aren't covered. nflverse has 112 stadium ID and name combinations against this file's 59 rows, so silver needs a crosswalk.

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
-- MAGIC ## Profile the file before deciding how to clean it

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
