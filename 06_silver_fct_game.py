# Databricks notebook source
# MAGIC %md
# MAGIC # 06 Silver: game fact table
# MAGIC One row per NFL game, keyed on the nflverse game ID. Each game points to one stadium in the stadium table, and its weather comes from the hourly table for that stadium during the game.
# MAGIC
# MAGIC **Decisions**
# MAGIC 1. **Kickoff is converted from Eastern to UTC** with a real time zone conversion, so daylight saving time is handled. nflverse stores every kickoff in Eastern no matter where the game was played. Using the raw value would put West Coast games 3 hours off.
# MAGIC 2. **Game weather is the 4 hourly readings starting at the kickoff hour,** since a game lasts about 3 hours: average temperature and wind, max gust, and total rain and snow. I also keep the kickoff hour temperature. One reading at kickoff would miss weather that rolls in during the game.
# MAGIC 3. **Flags instead of deletes.** Unplayed games, missing lines, missing kickoff times (the whole 1999 season, 259 games), domes and international games all stay in the table with yes/no flags. Only rows that are actually wrong go to quarantine.
# MAGIC 4. **Two flags drive the metrics.** Weather eligible means played, has a line, has a kickoff time, open air, in the US, and a full weather window. Dome control means the same thing but with a dome or closed roof. Domes are the comparison group because they cover the same seasons and lines but have no weather. I didn't guess kickoff times for 1999, because a wrong hour means wrong weather and nobody would notice later.
# MAGIC 5. **I check my weather against nflverse's.** nflverse records its own temperature and wind for outdoor games, so I compare the two instead of trusting either one blindly.
# MAGIC
# MAGIC **What I could have done instead.** One wide table with every column from all three sources. It's easier to query, but stadium details would repeat on every game, and fixing one stadium's coordinates would mean rewriting thousands of rows.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.conf.set("spark.sql.session.timeZone", "UTC")

CATALOG      = "nfl_weather"
GAMES_RAW    = f"{CATALOG}.bronze.nflverse_games_raw"
DIM_STADIUM  = f"{CATALOG}.silver.dim_stadium"
WEATHER      = f"{CATALOG}.silver.fct_weather_hourly"
TARGET_TABLE = f"{CATALOG}.silver.fct_game"
QUARANTINE   = f"{CATALOG}.silver.fct_game_quarantine"

GAME_WINDOW_HOURS = 4   # hours of weather per game, starting at the kickoff hour

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Type the newest snapshot of each game
# MAGIC Values that won't convert become blanks instead of failing the run. The checks in the next step catch those blanks.

# COMMAND ----------

raw = spark.table(GAMES_RAW)
snapshots = raw.select("_source_file").distinct().count()

latest = (
    raw.withColumn("_rn", F.row_number().over(
        Window.partitionBy("game_id").orderBy(F.col("_source_file_modified_at").desc(), F.col("_ingested_at").desc())))
    .where("_rn = 1")
)

def num(col, t):
    return F.expr(f"try_cast({col} AS {t})")

typed = latest.select(
    F.col("game_id"),
    num("season", "INT").alias("season"),
    F.col("game_type"),
    num("week", "INT").alias("week"),
    num("gameday", "DATE").alias("game_date"),
    F.col("gametime").alias("kickoff_time_et"),
    # try_to_timestamp gives a blank instead of an error for 1999 games, which have no kickoff time
    F.to_utc_timestamp(F.expr("try_to_timestamp(concat_ws(' ', gameday, gametime), 'yyyy-MM-dd HH:mm')"),
                       "America/New_York").alias("kickoff_at_utc"),
    F.col("away_team"), F.col("home_team"),
    num("away_score", "INT").alias("away_score"),
    num("home_score", "INT").alias("home_score"),
    num("total", "INT").alias("total_points"),
    num("spread_line", "DOUBLE").alias("spread_line"),
    num("total_line", "DOUBLE").alias("total_line"),
    F.col("location"),
    F.col("roof"),
    F.col("surface"),
    F.col("stadium_id"),
    F.col("stadium").alias("stadium_name_on_game"),
    num("temp", "DOUBLE").alias("nflverse_temperature_f"),
    num("wind", "DOUBLE").alias("nflverse_wind_mph"),
    F.col("_source_file"),
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Validate
# MAGIC Rows that are actually wrong go to quarantine. Missing values that are expected, like unplayed games or games with no line, get flags instead.

# COMMAND ----------

dim = spark.table(DIM_STADIUM).select("stadium_id", "stadium_name", "is_international")

# Names used for home games at each stadium_id: a neutral game whose name isn't one of them is mis-tagged (e.g. 2026_05_PHI_JAX)
home_names = typed.where("location = 'Home'").groupBy("stadium_id").agg(F.collect_set("stadium_name_on_game").alias("home_names"))

checked = typed.join(dim, "stadium_id", "left").join(home_names, "stadium_id", "left")

played = F.col("away_score").isNotNull() & F.col("home_score").isNotNull()
rules = {
    "missing_game_date":        F.col("game_date").isNull(),
    "unparseable_kickoff":      (F.coalesce(F.col("kickoff_time_et"), F.lit("")) != "") & F.col("kickoff_at_utc").isNull(),  # present but garbage
    "unknown_stadium_id":       F.col("stadium_name").isNull(),                     # FK check against dim_stadium
    "negative_score":           (F.col("away_score") < 0) | (F.col("home_score") < 0),
    "total_mismatch":           played & (F.col("total_points") != F.col("away_score") + F.col("home_score")),
    "total_line_out_of_range":  F.col("total_line").isNotNull() & ~F.col("total_line").between(20, 75),
    "spread_line_out_of_range": F.col("spread_line").isNotNull() & ~F.col("spread_line").between(-30, 30),
    "season_date_mismatch":     ~F.year("game_date").between(F.col("season"), F.col("season") + 1),
    "bad_roof_value":           ~F.coalesce(F.col("roof"), F.lit("")).isin("outdoors", "open", "closed", "dome", ""),
}
reasons = F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in rules.items()]), lambda x: x.isNotNull())
checked = checked.withColumn("quarantine_reasons", reasons)

good = checked.where(F.size("quarantine_reasons") == 0)
bad  = checked.where(F.size("quarantine_reasons") > 0)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Attach game weather

# COMMAND ----------

weather = spark.table(WEATHER)
kickoff_hour = F.date_trunc("hour", F.col("g.kickoff_at_utc"))

game_weather = (
    good.alias("g")
    .join(weather.alias("w"),
          (F.col("g.stadium_id") == F.col("w.stadium_id"))
          & (F.col("w.observed_at_utc") >= kickoff_hour)
          & (F.col("w.observed_at_utc") < kickoff_hour + F.expr(f"INTERVAL {GAME_WINDOW_HOURS} HOURS")),
          "inner")
    .groupBy("g.game_id")
    .agg(
        F.count("*").alias("weather_hours_matched"),
        F.max(F.when(F.col("w.observed_at_utc") == kickoff_hour, F.col("w.temperature_f"))).alias("kickoff_temperature_f"),
        F.round(F.avg("w.temperature_f"), 1).alias("game_avg_temperature_f"),
        F.round(F.avg("w.wind_speed_mph"), 1).alias("game_avg_wind_mph"),
        F.round(F.max("w.wind_gust_mph"), 1).alias("game_max_gust_mph"),
        F.round(F.sum("w.precipitation_in"), 2).alias("game_precipitation_in"),
        F.round(F.sum("w.snowfall_in"), 2).alias("game_snowfall_in"),
    )
)

is_played     = F.col("total_points").isNotNull()
has_kickoff   = F.col("kickoff_at_utc").isNotNull()
has_line      = F.col("total_line").isNotNull()
is_open_air   = F.col("roof").isin("outdoors", "open")
is_roofed     = F.col("roof").isin("dome", "closed")
is_neutral    = F.col("location") == "Neutral"
stadium_suspect = is_neutral & ~F.coalesce(F.array_contains("home_names", F.col("stadium_name_on_game")), F.lit(False))
is_us         = ~F.coalesce(F.col("is_international"), F.lit(False))
full_weather  = F.coalesce(F.col("weather_hours_matched"), F.lit(0)) == GAME_WINDOW_HOURS

fct = (
    good.join(game_weather, "game_id", "left")
    .withColumn("is_played", is_played)
    .withColumn("has_kickoff_time", has_kickoff)
    .withColumn("has_total_line", has_line)
    .withColumn("is_open_air", F.coalesce(is_open_air, F.lit(False)))
    .withColumn("is_neutral_site", is_neutral)
    .withColumn("is_international", ~is_us)
    .withColumn("is_stadium_id_suspect", F.coalesce(stadium_suspect, F.lit(False)))
    .withColumn("weather_hours_matched", F.coalesce(F.col("weather_hours_matched"), F.lit(0)).cast("int"))
    .withColumn("is_weather_eligible",
                is_played & has_line & has_kickoff & F.coalesce(is_open_air, F.lit(False)) & is_us
                & ~F.col("is_stadium_id_suspect") & full_weather)
    .withColumn("is_dome_control",
                is_played & has_line & has_kickoff & F.coalesce(is_roofed, F.lit(False)) & is_us & ~F.col("is_stadium_id_suspect"))
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Write the table

# COMMAND ----------

spark.sql(f"""
  CREATE OR REPLACE TABLE {TARGET_TABLE} (
    game_id                 STRING    NOT NULL COMMENT 'nflverse game id, e.g. 2007_20_NYG_GB',
    season                  INT       NOT NULL COMMENT 'NFL season (January playoff games belong to the previous year\\'s season)',
    game_type               STRING             COMMENT 'REG | WC | DIV | CON | SB',
    week                    INT                COMMENT 'Week of the season',
    game_date               DATE      NOT NULL COMMENT 'Game date (local to the schedule, Eastern)',
    kickoff_time_et         STRING             COMMENT 'Kickoff time as nflverse stores it: 24-hour Eastern time',
    kickoff_at_utc          TIMESTAMP          COMMENT 'Kickoff converted to UTC (DST-aware). Null for the 1999 season: nflverse has no kickoff times for it',
    away_team               STRING             COMMENT 'nflverse team code',
    home_team               STRING             COMMENT 'nflverse team code',
    away_score              INT                COMMENT 'Null if not played yet',
    home_score              INT                COMMENT 'Null if not played yet',
    total_points            INT                COMMENT 'away_score + home_score',
    spread_line             DOUBLE             COMMENT 'Closing spread from the home team\\'s perspective (nflverse convention)',
    total_line              DOUBLE             COMMENT 'Closing over/under line',
    location                STRING             COMMENT 'Home | Neutral',
    roof                    STRING             COMMENT 'Per-game roof status: outdoors | open | closed | dome (blank = unknown, future games)',
    surface                 STRING             COMMENT 'Playing surface',
    stadium_id              STRING    NOT NULL COMMENT 'FK to dim_stadium',
    stadium_name_on_game    STRING             COMMENT 'Stadium name nflverse put on this game row',
    nflverse_temperature_f  DOUBLE             COMMENT 'nflverse/PFR reported temperature (open-air games only); used to cross-check Open-Meteo',
    nflverse_wind_mph       DOUBLE             COMMENT 'nflverse/PFR reported wind (open-air games only)',
    weather_hours_matched   INT       NOT NULL COMMENT 'Hourly weather rows found in the game window (4 = complete)',
    kickoff_temperature_f   DOUBLE             COMMENT 'Open-Meteo temperature in the kickoff hour, °F',
    game_avg_temperature_f  DOUBLE             COMMENT 'Average temperature over the 4-hour game window, °F',
    game_avg_wind_mph       DOUBLE             COMMENT 'Average wind speed over the game window, mph',
    game_max_gust_mph       DOUBLE             COMMENT 'Max wind gust in the game window, mph',
    game_precipitation_in   DOUBLE             COMMENT 'Total precipitation in the game window, inches',
    game_snowfall_in        DOUBLE             COMMENT 'Total snowfall in the game window, inches',
    is_played               BOOLEAN   NOT NULL COMMENT 'Final score exists',
    has_kickoff_time        BOOLEAN   NOT NULL COMMENT 'Kickoff time known (false for all 259 games of the 1999 season)',
    has_total_line          BOOLEAN   NOT NULL COMMENT 'Closing total line exists',
    is_open_air             BOOLEAN   NOT NULL COMMENT 'roof is outdoors or open',
    is_neutral_site         BOOLEAN   NOT NULL COMMENT 'location = Neutral',
    is_international        BOOLEAN   NOT NULL COMMENT 'Played outside the US',
    is_stadium_id_suspect   BOOLEAN   NOT NULL COMMENT 'Neutral game whose stadium name does not match the home stadium for its stadium_id (mis-tagged)',
    is_weather_eligible     BOOLEAN   NOT NULL COMMENT 'Played, has total line, kickoff time known, open-air, US, trusted stadium, full weather window',
    is_dome_control         BOOLEAN   NOT NULL COMMENT 'Played, has total line, kickoff time known, roof dome/closed, US: the no-weather control group (same seasons as the weather group)',
    _source_file            STRING             COMMENT 'Bronze snapshot this row came from',
    _built_at               TIMESTAMP          COMMENT 'When this table was rebuilt',
    CONSTRAINT pk_fct_game PRIMARY KEY (game_id),
    CONSTRAINT fk_fct_game_stadium FOREIGN KEY (stadium_id) REFERENCES {DIM_STADIUM}(stadium_id)
  )
  COMMENT 'One row per NFL game since 1999 with closing lines, conformed stadium and game-window weather. Built from all three sources.'
""")
spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD CONSTRAINT total_is_sum CHECK (total_points IS NULL OR total_points = away_score + home_score)")
spark.sql(f"ALTER TABLE {TARGET_TABLE} ADD CONSTRAINT eligible_has_weather CHECK (NOT is_weather_eligible OR game_avg_wind_mph IS NOT NULL)")

(fct.withColumn("_built_at", F.current_timestamp())
    .select(spark.table(TARGET_TABLE).columns)
    .write.mode("append").saveAsTable(TARGET_TABLE))

(bad.drop("home_names").withColumn("_built_at", F.current_timestamp())
    .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE))

# COMMAND ----------

# Nothing lost: every bronze game is either in fct_game or in quarantine, exactly once
n_bronze = latest.count()
n_good = spark.table(TARGET_TABLE).count()
n_bad = spark.table(QUARANTINE).count()
print(f"bronze snapshots: {snapshots} | distinct games: {n_bronze} | fct_game: {n_good} | quarantine: {n_bad}")
assert n_good + n_bad == n_bronze, "Rows lost or duplicated between bronze and silver"

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Results

# COMMAND ----------

# The funnel: how many games survive each filter on the way to the weather metrics
display(spark.sql(f"""
  SELECT COUNT(*)                                                         AS all_games,
         SUM(CAST(is_played AS INT))                                      AS played,
         SUM(CAST(is_played AND NOT has_kickoff_time AS INT))             AS played_no_kickoff_time,
         SUM(CAST(is_played AND has_total_line AS INT))                   AS played_with_line,
         SUM(CAST(is_played AND has_total_line AND is_open_air AS INT))   AS open_air_with_line,
         SUM(CAST(is_weather_eligible AS INT))                            AS weather_eligible,
         SUM(CAST(is_dome_control AS INT))                                AS dome_control,
         SUM(CAST(is_stadium_id_suspect AS INT))                          AS stadium_id_suspect,
         SUM(CAST(is_played AND has_total_line AND is_open_air AND NOT is_international
                  AND NOT is_stadium_id_suspect AND weather_hours_matched < 4 AS INT)) AS open_air_missing_weather
  FROM {TARGET_TABLE}
"""))

# COMMAND ----------

# Quarantine: what was wrong
display(spark.sql(f"""
  SELECT reason, COUNT(*) AS games, COLLECT_LIST(game_id) AS example_games
  FROM {QUARANTINE} LATERAL VIEW explode(quarantine_reasons) AS reason
  GROUP BY reason ORDER BY games DESC
"""))

# COMMAND ----------

# Cross-source check: Open-Meteo kickoff temperature vs. nflverse's reported temperature
display(spark.sql(f"""
  SELECT COUNT(*)                                                    AS games_compared,
         ROUND(CORR(kickoff_temperature_f, nflverse_temperature_f), 3) AS temperature_correlation,
         ROUND(AVG(ABS(kickoff_temperature_f - nflverse_temperature_f)), 1) AS mean_abs_diff_f,
         ROUND(CORR(game_avg_wind_mph, nflverse_wind_mph), 3)         AS wind_correlation,
         SUM(CASE WHEN ABS(kickoff_temperature_f - nflverse_temperature_f) > 15 THEN 1 ELSE 0 END) AS games_off_by_15f_plus
  FROM {TARGET_TABLE}
  WHERE is_weather_eligible AND nflverse_temperature_f IS NOT NULL
"""))

# COMMAND ----------

# The famous one: 2008 NFC Championship at Lambeau (nflverse says -1 °F, 12 mph)
display(spark.sql(f"""
  SELECT game_id, kickoff_time_et, kickoff_at_utc, nflverse_temperature_f, kickoff_temperature_f,
         nflverse_wind_mph, game_avg_wind_mph, game_max_gust_mph
  FROM {TARGET_TABLE} WHERE game_id = '2007_20_NYG_GB'
"""))
