# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates the catalog, the three schemas and the two volumes. Everything uses IF NOT EXISTS, so running it again is safe.
# MAGIC
# MAGIC | Object | What it's for |
# MAGIC |---|---|
# MAGIC | nfl weather catalog | The whole project. One catalog means one thing to grant access to. |
# MAGIC | bronze schema | Raw tables. Every column is text, plus columns saying which file each row came from and when it loaded. |
# MAGIC | silver schema | Cleaned and checked tables: the stadium, hourly weather and game tables, plus quarantine tables for bad rows. |
# MAGIC | gold schema | The metrics. The dashboard only reads from here. |
# MAGIC | landing volume | Where raw files land before they're loaded. |
# MAGIC | checkpoints volume | Where Auto Loader keeps track of what it has already loaded. I keep it apart from the data so I can reset one without touching the other. |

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
