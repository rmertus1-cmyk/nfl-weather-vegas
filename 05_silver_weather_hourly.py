# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Silver: `fct_weather_hourly` (parse the raw weather responses)
# MAGIC
# MAGIC Turns the raw Open-Meteo JSON in bronze (one big blob per stadium × season) into one row per stadium per hour.
# MAGIC
# MAGIC **Grain:** one row per `stadium_id` × `observed_at_utc` (hour). **Key:** (`stadium_id`, `observed_at_utc`).
# MAGIC
# MAGIC **Decisions:**
# MAGIC 1. **Everything in UTC.** The API was asked for `timezone=GMT`, and this notebook sets the Spark session to UTC so timestamps are never silently shifted. nflverse kickoff times are Eastern; notebook 06 converts them to UTC before joining.
# MAGIC 2. **Explicit schema for the JSON** instead of letting Spark infer it. If Open-Meteo changes the response shape, parsing produces nulls that the validation below catches, instead of a silently different table.
# MAGIC 3. **Bad rows are quarantined, not dropped.** Rows with missing or impossible values go to `fct_weather_hourly_quarantine` with the reason, so the paper can show what was caught.
# MAGIC 4. **Full rebuild on every run** (`CREATE OR REPLACE`). The table is about 3 million narrow rows; rebuilding takes seconds and can never drift from bronze.
# MAGIC
# MAGIC **Alternative considered:** `MERGE` only the new responses into the table (incremental). **Tradeoff:** less work per run, but a parsing fix would only apply to new data unless you remember to backfill. At this size the rebuild is cheap; at 1000x it wouldn't be (paper: scaling section).
# MAGIC
# MAGIC **Docs followed:** [PySpark from_json / explode](https://spark.apache.org/docs/latest/api/python/) · [Constraints](https://docs.databricks.com/aws/en/tables/constraints) · [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api)
# MAGIC
# MAGIC > ✏️ TODO (Rab): rewrite in your own words; screenshot the validation outputs.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, IntegerType, MapType, StringType, StructField, StructType
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")   # decision 1

CATALOG      = "nfl_weather"
SOURCE_TABLE = f"{CATALOG}.bronze.open_meteo_hourly_raw"
TARGET_TABLE = f"{CATALOG}.silver.fct_weather_hourly"
QUARANTINE   = f"{CATALOG}.silver.fct_weather_hourly_quarantine"

VARIABLES = ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m"]

RESPONSE_SCHEMA = StructType([                       # decision 2
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("utc_offset_seconds", IntegerType()),
    StructField("hourly_units", MapType(StringType(), StringType())),
    StructField("hourly", StructType(
        [StructField("time", ArrayType(StringType()))] +
        [StructField(v, ArrayType(DoubleType())) for v in VARIABLES]
    )),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parse
# MAGIC Keep only successful responses. If the same window was fetched twice (e.g. a partial current season, fetched again later), keep the latest fetch.

# COMMAND ----------

raw = (
    spark.table(SOURCE_TABLE)
    .where("http_status = 200")
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("location_key", "start_date").orderBy(F.col("fetched_at").desc())))
    .where("_rn = 1")
    .withColumn("r", F.from_json("response_body", RESPONSE_SCHEMA))
)

hourly = (
    raw.select(
        F.col("location_key").alias("stadium_id"),
        F.col("latitude").alias("requested_latitude"),
        F.col("longitude").alias("requested_longitude"),
        F.col("r.latitude").alias("grid_latitude"),        # Open-Meteo snaps to its grid cell
        F.col("r.longitude").alias("grid_longitude"),
        F.col("r.utc_offset_seconds").alias("utc_offset_seconds"),
        F.col("r.hourly_units").alias("hourly_units"),
        F.col("fetched_at"),
        F.explode(F.arrays_zip(*[F.col(f"r.hourly.{c}") for c in ["time"] + VARIABLES])).alias("h"),
    )
    .select(
        "stadium_id", "requested_latitude", "requested_longitude", "grid_latitude", "grid_longitude",
        "utc_offset_seconds", "hourly_units", "fetched_at",
        F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm").alias("observed_at_utc"),
        F.col("h.temperature_2m").alias("temperature_f"),
        F.col("h.precipitation").alias("precipitation_in"),
        F.col("h.snowfall").alias("snowfall_in"),
        F.col("h.wind_speed_10m").alias("wind_speed_mph"),
        F.col("h.wind_gusts_10m").alias("wind_gust_mph"),
    )
)

# Same stadium-hour can appear in two responses only if windows overlap; keep the latest fetch
hourly = (
    hourly.withColumn("_rn", F.row_number().over(
        Window.partitionBy("stadium_id", "observed_at_utc").orderBy(F.col("fetched_at").desc())))
    .where("_rn = 1").drop("_rn")
)
hourly.cache()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Validate
# MAGIC Each rule gives a reason code. A row that breaks any rule goes to quarantine with all its reasons.
# MAGIC Ranges are deliberately wide (physically possible in the US), so they catch parsing errors and sensor garbage, not real extreme weather.

# COMMAND ----------

rules = {
    "missing_timestamp":    F.col("observed_at_utc").isNull(),
    "missing_temperature":  F.col("temperature_f").isNull(),
    "missing_wind":         F.col("wind_speed_mph").isNull(),
    "temperature_out_of_range": ~F.col("temperature_f").between(-60, 130),
    "wind_out_of_range":    ~F.col("wind_speed_mph").between(0, 120),
    "gust_out_of_range":    ~F.col("wind_gust_mph").between(0, 180),
    "negative_precipitation": F.col("precipitation_in") < 0,
    "negative_snowfall":    F.col("snowfall_in") < 0,
    "not_utc_response":     F.col("utc_offset_seconds") != 0,
}
reasons = F.filter(
    F.array(*[F.when(cond, F.lit(name)) for name, cond in rules.items()]),
    lambda x: x.isNotNull(),
)
checked = hourly.withColumn("quarantine_reasons", reasons)

good = checked.where(F.size("quarantine_reasons") == 0).drop("quarantine_reasons", "hourly_units", "utc_offset_seconds")
bad  = checked.where(F.size("quarantine_reasons") > 0)

# COMMAND ----------

# Units must be the same in every response (we asked for °F / mph / inch). One distinct value per variable, or stop.
units = (hourly.select(F.explode("hourly_units").alias("variable", "unit"))
               .groupBy("variable").agg(F.collect_set("unit").alias("units")))
display(units)
inconsistent = [r.variable for r in units.collect() if len(r.units) != 1]
assert not inconsistent, f"Inconsistent units across responses for: {inconsistent}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Write (explicit schema + constraints)

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TABLE {TARGET_TABLE} (
    stadium_id           STRING    NOT NULL COMMENT 'nflverse stadium_id (FK to dim_stadium)',
    observed_at_utc      TIMESTAMP NOT NULL COMMENT 'Start of the hour, UTC',
    temperature_f        DOUBLE    NOT NULL COMMENT 'Air temperature at 2 m, °F',
    precipitation_in     DOUBLE             COMMENT 'Rain + snow water equivalent in the preceding hour, inches',
    snowfall_in          DOUBLE             COMMENT 'Snowfall in the preceding hour, inches',
    wind_speed_mph       DOUBLE    NOT NULL COMMENT 'Wind speed at 10 m, mph',
    wind_gust_mph        DOUBLE             COMMENT 'Max wind gust at 10 m in the preceding hour, mph',
    requested_latitude   DOUBLE             COMMENT 'Stadium latitude sent to the API',
    requested_longitude  DOUBLE             COMMENT 'Stadium longitude sent to the API',
    grid_latitude        DOUBLE             COMMENT 'Latitude of the weather-model grid cell the API returned',
    grid_longitude       DOUBLE             COMMENT 'Longitude of the weather-model grid cell',
    fetched_at           STRING             COMMENT 'When the source response was fetched',
    _built_at            TIMESTAMP          COMMENT 'When this table was rebuilt',
    CONSTRAINT pk_fct_weather_hourly PRIMARY KEY (stadium_id, observed_at_utc)
  )
  COMMENT 'Hourly weather at each open-air NFL stadium during NFL seasons (Sep 1 to Feb 20). Source: Open-Meteo archive API. All times UTC.'
""")
spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD CONSTRAINT valid_temperature CHECK (temperature_f BETWEEN -60 AND 130)")
spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD CONSTRAINT valid_wind CHECK (wind_speed_mph BETWEEN 0 AND 120)")

(good.withColumn("_built_at", F.current_timestamp())
     .select(spark.table(TARGET_TABLE).columns)
     .write.mode("append").saveAsTable(TARGET_TABLE))

(bad.withColumn("_built_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Evidence for the paper

# COMMAND ----------

display(spark.sql(f"""
  SELECT (SELECT COUNT(*) FROM {TARGET_TABLE})                 AS good_rows,
         (SELECT COUNT(*) FROM {QUARANTINE})                   AS quarantined_rows,
         (SELECT COUNT(DISTINCT stadium_id) FROM {TARGET_TABLE}) AS stadiums,
         (SELECT MIN(observed_at_utc) FROM {TARGET_TABLE})     AS first_hour_utc,
         (SELECT MAX(observed_at_utc) FROM {TARGET_TABLE})     AS last_hour_utc
"""))

# COMMAND ----------

# What got quarantined, and why
display(spark.sql(f"""
  SELECT reason, COUNT(*) AS rows, COUNT(DISTINCT stadium_id) AS stadiums
  FROM {QUARANTINE} LATERAL VIEW explode(quarantine_reasons) AS reason
  GROUP BY reason ORDER BY rows DESC
"""))

# COMMAND ----------

# How far is the weather-model grid cell from the stadium? (Open-Meteo snaps to its grid; this is a real limitation to state)
display(spark.sql(f"""
  SELECT stadium_id,
         ROUND(MAX(2 * 3958.8 * ASIN(SQRT(
           POWER(SIN(RADIANS(grid_latitude - requested_latitude) / 2), 2) +
           COS(RADIANS(requested_latitude)) * COS(RADIANS(grid_latitude)) *
           POWER(SIN(RADIANS(grid_longitude - requested_longitude) / 2), 2)))), 2) AS grid_distance_miles
  FROM {TARGET_TABLE}
  GROUP BY stadium_id
  ORDER BY grid_distance_miles DESC
"""))

# COMMAND ----------

# Sanity check against a famous game: the 2008 NFC Championship (Giants at Packers, Lambeau Field).
# nflverse: game_id 2007_20_NYG_GB, kickoff 18:30 ET = 23:30 UTC, and nflverse's own temp/wind fields say -1 °F, 12 mph.
# If Open-Meteo agrees within a few degrees, the UTC handling and the stadium coordinates are both right.
display(spark.sql(f"""
  SELECT observed_at_utc, temperature_f, wind_speed_mph, wind_gust_mph
  FROM {TARGET_TABLE}
  WHERE stadium_id = 'GNB00' AND observed_at_utc BETWEEN '2008-01-20 22:00:00' AND '2008-01-21 03:00:00'
  ORDER BY observed_at_utc
"""))
