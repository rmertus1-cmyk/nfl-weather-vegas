-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 90 · Early test: do metric views work in this workspace?
-- MAGIC The assignment says to test a metric view early and fall back to SQL views with documented logic if it fails.
-- MAGIC This builds a throwaway metric view on `silver.dim_stadium`, queries it, then drops it.
-- MAGIC
-- MAGIC **Docs followed:** [Create a metric view](https://docs.databricks.com/aws/en/uc-semantics/metric-views/create) (YAML spec `version: 1.1`).
-- MAGIC
-- MAGIC Result (fill in): ✅ works / ❌ fails with: ______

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
