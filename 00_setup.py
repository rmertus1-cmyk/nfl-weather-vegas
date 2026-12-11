# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — catalog, schemas, volumes
# MAGIC
# MAGIC Creates the Unity Catalog objects every other notebook depends on. Safe to re-run (everything is `IF NOT EXISTS`).
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | `nfl_weather` (catalog) | Everything for this project. One catalog = one thing to share with the instructor. |
# MAGIC | `nfl_weather.bronze` | Raw tables, all columns as strings, plus ingestion metadata (`_source_file`, `_ingested_at`, …). |
# MAGIC | `nfl_weather.silver` | Typed, validated, conformed tables: `dim_*` and `fct_*`, plus `*_quarantine` for rejected rows. |
# MAGIC | `nfl_weather.gold` | Metric views / named metrics. The only layer the dashboard reads. |
# MAGIC | `nfl_weather.bronze.landing` (volume) | Where raw files land before ingestion (downloads, uploads, API responses). |
# MAGIC | `nfl_weather.bronze.checkpoints` (volume) | Auto Loader schema + checkpoint state. Kept apart from data on purpose. |
# MAGIC
# MAGIC **Docs followed:** [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) · [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) (volumes with absolute paths, no DBFS)
# MAGIC
# MAGIC **Free Edition note:** if `CREATE CATALOG` is refused in your workspace, change `CATALOG` below to `workspace` (the default catalog) and change it in the other notebooks too.

# COMMAND ----------

CATALOG = "nfl_weather"

spark.sql(f"""
  CREATE CATALOG IF NOT EXISTS {CATALOG}
  COMMENT 'NFL weather vs. Vegas lines: course project (UMD MIM). Bronze/silver/gold medallion.'
""")

for schema, comment in [
    ("bronze", "Raw data kept close to source: string columns + ingestion metadata. Append-only."),
    ("silver", "Typed, validated, deduplicated, conformed. Star schema: dim_* and fct_* tables, *_quarantine for rejects."),
    ("gold",   "Semantic layer: named metrics with documented formula, grain and owner. Dashboard reads only from here."),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.landing COMMENT 'Raw files as received from each source.'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints COMMENT 'Auto Loader schema and checkpoint state.'")

# COMMAND ----------

# Landing folders, one per source. Absolute /Volumes paths only (no DBFS, no relative paths).
for path in [
    f"/Volumes/{CATALOG}/bronze/landing/nflverse/games",
    f"/Volumes/{CATALOG}/bronze/landing/weatherdata/stadiums",
    f"/Volumes/{CATALOG}/bronze/landing/open_meteo/hourly",
]:
    dbutils.fs.mkdirs(path)
    print("ready:", path)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.bronze"))
