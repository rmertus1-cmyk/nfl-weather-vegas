-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 07 Gold: metrics
-- MAGIC
-- MAGIC **The question.** Does the betting market fully account for weather? If Vegas lowers the over/under for wind and rain by as much as scoring actually drops, the miss (final points minus the line) should look the same in bad weather as in domes.
-- MAGIC
-- MAGIC **Two pieces**
-- MAGIC 1. An analysis view with one row per game. It holds the weather bucket definitions (what counts as windy, rainy or freezing), so every metric and every filter uses the same cutoffs.
-- MAGIC 2. A metric view on top of it that holds the metric formulas. The dashboard only reads from this.
-- MAGIC
-- MAGIC **Which games.** Weather eligible games and dome control games from the game table, 2000 onward.
-- MAGIC
-- MAGIC **Why a metric view.** A ratio like an under rate can't be re-averaged correctly by season or stadium from a normal view, because an average of averages is wrong. A metric view stores the formula and computes it at whatever level the dashboard asks for. The downside is that it's newer and tools outside Databricks don't understand it, which is why I tested it first in notebook 90.
-- MAGIC
-- MAGIC **The bucket decision (made after looking at the data, Dec 11).** My first draft had four wind buckets: under 10, 10 to 15, 15 to 20, and 20+ mph. The model wind turned out to be low and bunched up, with a median of 7.0 mph, a 95th percentile of 15.2 and a 99th of 19.7. The 20+ bucket had only 48 games, which is too few for a stable rate. The pattern also went the wrong way (15 to 20 looked better for the line than 10 to 15), which is what noisy wind data looks like, and Open-Meteo wind only correlates 0.67 with nflverse's stadium wind. So I merged 15 to 20 and 20+ into one Windy (15+ mph) bucket with about 300 games. I didn't use percentile buckets because "top 10% of wind" is harder to picture than a number in mph.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 1. Analysis view with the bucket definitions

-- COMMAND ----------

CREATE OR REPLACE VIEW nfl_weather.gold.vw_game_weather
COMMENT 'One row per analysis game (open-air weather-eligible games + dome control games, 2000 onward). Holds the shared weather bucket definitions. Built from silver.fct_game + silver.dim_stadium.'
AS
SELECT
  g.game_id,
  g.season,
  CASE WHEN g.game_type = 'REG' THEN 'Regular season' ELSE 'Playoffs' END          AS game_type_group,
  CASE WHEN g.season < 2010 THEN '2000-2009'
       WHEN g.season < 2020 THEN '2010-2019'
       ELSE '2020+' END                                                              AS era,
  g.home_team,
  g.away_team,
  d.stadium_name,
  CASE WHEN g.is_weather_eligible THEN 'Open-air' ELSE 'Dome control' END          AS analysis_group,
  g.total_points,
  g.total_line,
  g.total_points - g.total_line                                                     AS total_miss_pts,
  g.game_avg_temperature_f,
  g.game_avg_wind_mph,
  g.game_max_gust_mph,
  g.game_precipitation_in,
  g.game_snowfall_in,
  -- Bucket definitions (single source of truth). Dome games get 'Dome' so filters never mix them in by accident.
  CASE WHEN NOT g.is_weather_eligible   THEN 'Dome'
       WHEN g.game_avg_wind_mph < 10    THEN '1 Calm (<10 mph)'
       WHEN g.game_avg_wind_mph < 15    THEN '2 Breezy (10-15 mph)'
       ELSE                                  '3 Windy (15+ mph)' END                    AS wind_bucket,   -- 15-20 and 20+ merged: see decision below
  CASE WHEN NOT g.is_weather_eligible   THEN 'Dome'
       WHEN g.game_snowfall_in >= 0.1   THEN '3 Snow'
       WHEN g.game_precipitation_in >= 0.05 THEN '2 Rain'
       ELSE                                  '1 Dry' END                                AS precipitation_bucket,
  CASE WHEN NOT g.is_weather_eligible   THEN 'Dome'
       WHEN g.game_avg_temperature_f < 32 THEN '1 Freezing (<32 F)'
       WHEN g.game_avg_temperature_f < 50 THEN '2 Cold (32-49 F)'
       WHEN g.game_avg_temperature_f < 75 THEN '3 Mild (50-74 F)'
       ELSE                                    '4 Hot (75+ F)' END                      AS temperature_bucket,
  (g.is_weather_eligible AND (g.game_avg_wind_mph >= 15 OR g.game_precipitation_in >= 0.05 OR g.game_snowfall_in >= 0.1))
                                                                                     AS is_bad_weather
FROM nfl_weather.silver.fct_game g
JOIN nfl_weather.silver.dim_stadium d ON g.stadium_id = d.stadium_id
WHERE g.is_weather_eligible OR g.is_dome_control;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 2. Metric view
-- MAGIC
-- MAGIC | Metric | Formula | Grain | Sources | Owner |
-- MAGIC |---|---|---|---|---|
-- MAGIC | games | count of analysis games | game | games | Rab Mertus |
-- MAGIC | avg total miss pts | average of final points minus the closing total | game, rolls up to any level | games (plus weather and stadium when split by bucket) | Rab Mertus |
-- MAGIC | under rate pct | share of games that finish under the total, pushes left out | game, rolls up to any level | games | Rab Mertus |
-- MAGIC | **high wind vs dome gap pts** (KPI) | average miss in open-air games with 15+ mph wind minus average miss in dome games | game, rolls up to any level | **all three** | Rab Mertus |
-- MAGIC | **bad weather under rate pct** | under rate in open-air games with 15+ mph wind, 0.05+ in of rain or 0.1+ in of snow | game, rolls up to any level | **all three** | Rab Mertus |
-- MAGIC | **wind priced in pct** | (calm line minus windy line) divided by (calm points minus windy points), open air only. 100% means the line fully accounts for wind | game, rolls up to any level | **all three** | Rab Mertus |
-- MAGIC | **miss per 10mph wind pts** | 10 times the regression slope of the miss on game wind speed, open-air games | game, rolls up to any level | **all three** | Rab Mertus |
-- MAGIC
-- MAGIC **How to split them.** The four bold metrics compare two groups inside the formula (windy vs. calm, or open air vs. dome). Split them by season, era or game type, not by wind bucket or stadium, or one side of the comparison disappears and the result is blank. The dashboard follows this rule.
-- MAGIC
-- MAGIC **Why the bold metrics need all three sources.** The line and the score come from nflverse. Whether the game was open air, and where, comes from the stadium crosswalk. The wind, rain and snow come from Open-Meteo at those coordinates. Take away any one and the metric can't be calculated.

-- COMMAND ----------

CREATE OR REPLACE VIEW nfl_weather.gold.mv_weather_vs_vegas
WITH METRICS LANGUAGE YAML AS
$$
  version: 1.1
  comment: "Does the betting market price in weather? Metrics on NFL closing over/under lines vs actual scoring, by game-window weather. Grain of source: one game. Owner: Rab Mertus."
  source: nfl_weather.gold.vw_game_weather
  fields:
    - name: season
      expr: source.season
    - name: era
      expr: source.era
    - name: game_type_group
      expr: source.game_type_group
    - name: analysis_group
      expr: source.analysis_group
    - name: stadium_name
      expr: source.stadium_name
    - name: home_team
      expr: source.home_team
    - name: wind_bucket
      expr: source.wind_bucket
    - name: precipitation_bucket
      expr: source.precipitation_bucket
    - name: temperature_bucket
      expr: source.temperature_bucket
  measures:
    - name: games
      expr: COUNT(1)
    - name: avg_total_miss_pts
      expr: ROUND(AVG(source.total_miss_pts), 2)
    - name: under_rate_pct
      expr: ROUND(100 * AVG(CASE WHEN source.total_points < source.total_line THEN 1.0
                                 WHEN source.total_points > source.total_line THEN 0.0 END), 1)
    - name: high_wind_vs_dome_gap_pts
      expr: ROUND(AVG(source.total_miss_pts) FILTER (WHERE source.analysis_group = 'Open-air' AND source.game_avg_wind_mph >= 15)
                - AVG(source.total_miss_pts) FILTER (WHERE source.analysis_group = 'Dome control'), 2)
    - name: bad_weather_under_rate_pct
      expr: ROUND(100 * AVG(CASE WHEN source.total_points < source.total_line THEN 1.0
                                 WHEN source.total_points > source.total_line THEN 0.0 END)
                       FILTER (WHERE source.is_bad_weather), 1)
    - name: wind_priced_in_pct
      expr: ROUND(100 * (AVG(source.total_line)   FILTER (WHERE source.analysis_group = 'Open-air' AND source.game_avg_wind_mph < 10)
                       - AVG(source.total_line)   FILTER (WHERE source.analysis_group = 'Open-air' AND source.game_avg_wind_mph >= 15))
                      / NULLIF(AVG(source.total_points) FILTER (WHERE source.analysis_group = 'Open-air' AND source.game_avg_wind_mph < 10)
                       - AVG(source.total_points) FILTER (WHERE source.analysis_group = 'Open-air' AND source.game_avg_wind_mph >= 15), 0), 1)
    - name: miss_per_10mph_wind_pts
      expr: ROUND(10 * REGR_SLOPE(source.total_miss_pts, source.game_avg_wind_mph) FILTER (WHERE source.analysis_group = 'Open-air'), 2)
$$;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 3. Check the metrics

-- COMMAND ----------

-- Headline numbers (this is the KPI tile)
SELECT MEASURE(games)                       AS games,
       MEASURE(high_wind_vs_dome_gap_pts)   AS high_wind_vs_dome_gap_pts,
       MEASURE(bad_weather_under_rate_pct)  AS bad_weather_under_rate_pct,
       MEASURE(wind_priced_in_pct)          AS wind_priced_in_pct,
       MEASURE(miss_per_10mph_wind_pts)     AS miss_per_10mph_wind_pts
FROM nfl_weather.gold.mv_weather_vs_vegas;

-- COMMAND ----------

-- The core comparison: how far off is the line, by wind bucket (domes are the baseline)
SELECT wind_bucket,
       MEASURE(games)              AS games,
       MEASURE(avg_total_miss_pts) AS avg_total_miss_pts,
       MEASURE(under_rate_pct)     AS under_rate_pct
FROM nfl_weather.gold.mv_weather_vs_vegas
GROUP BY wind_bucket
ORDER BY wind_bucket;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 4. Has the market learned?
-- MAGIC If Vegas used to miss wind but prices it in now, the finding is history. These metrics compare groups inside the formula, so splitting them by era is fine.

-- COMMAND ----------

SELECT era,
       MEASURE(games)                      AS games,
       MEASURE(wind_priced_in_pct)         AS wind_priced_in_pct,
       MEASURE(high_wind_vs_dome_gap_pts)  AS high_wind_vs_dome_gap_pts,
       MEASURE(bad_weather_under_rate_pct) AS bad_weather_under_rate_pct,
       MEASURE(miss_per_10mph_wind_pts)    AS miss_per_10mph_wind_pts
FROM nfl_weather.gold.mv_weather_vs_vegas
GROUP BY era
ORDER BY era;

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## 5. Are the bucket cutoffs sensible?
-- MAGIC Each bucket needs enough games to mean something. I check the counts and percentiles before trusting the metrics.

-- COMMAND ----------

SELECT
  COUNT(*)                                            AS open_air_games,
  PERCENTILE(game_avg_wind_mph, ARRAY(0.5, 0.75, 0.9, 0.95, 0.99)) AS wind_mph_p50_p75_p90_p95_p99,
  PERCENTILE(game_precipitation_in, ARRAY(0.5, 0.75, 0.9, 0.95))   AS precip_in_p50_p75_p90_p95,
  SUM(CASE WHEN game_snowfall_in >= 0.1 THEN 1 ELSE 0 END)         AS snow_games,
  PERCENTILE(game_avg_temperature_f, ARRAY(0.05, 0.25, 0.5, 0.75, 0.95)) AS temp_f_p5_p25_p50_p75_p95
FROM nfl_weather.gold.vw_game_weather
WHERE analysis_group = 'Open-air';

-- COMMAND ----------

SELECT analysis_group, wind_bucket, precipitation_bucket, COUNT(*) AS games
FROM nfl_weather.gold.vw_game_weather
GROUP BY ALL
ORDER BY analysis_group, wind_bucket, precipitation_bucket;
