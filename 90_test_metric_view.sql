-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 90 Test: do metric views work here?
-- MAGIC The assignment says to test a metric view early and fall back to SQL views if it doesn't work. This builds a throwaway metric view on the stadium table, queries it and drops it.
-- MAGIC
-- MAGIC **Result (Dec 10, 2026):** it works on Free Edition, so the gold layer uses metric views.

-- COMMAND ----------

CREATE OR REPLACE VIEW nfl_weather.gold.mv_test_stadium
WITH METRICS LANGUAGE YAML AS
$$
  version: 1.1
  source: nfl_weather.silver.dim_stadium
  fields:
    - name: coordinates_source
      expr: source.coordinates_source
  measures:
    - name: stadium_count
      expr: COUNT(1)
    - name: weather_stadium_pct
      expr: AVG(CASE WHEN source.needs_weather THEN 1.0 ELSE 0.0 END)
$$;

-- COMMAND ----------

SELECT coordinates_source,
       MEASURE(stadium_count)       AS stadium_count,
       MEASURE(weather_stadium_pct) AS weather_stadium_pct
FROM nfl_weather.gold.mv_test_stadium
GROUP BY coordinates_source
ORDER BY stadium_count DESC;

-- COMMAND ----------

DROP VIEW IF EXISTS nfl_weather.gold.mv_test_stadium;
