# Does Vegas underestimate the weather?

A Databricks lakehouse that joins 25+ years of NFL games and closing Vegas lines with hourly kickoff weather, to test whether the betting market prices wind, rain, snow and cold correctly.

Built on Databricks Free Edition (serverless): bronze → silver → gold medallion, a Lakeflow job, an AI/BI dashboard, and Delta Sharing.

## Sources

| # | Source | What it gives | Interface | Bronze method |
|---|---|---|---|---|
| 1 | nflverse `games.csv` | Every game since 1999: scores, kickoff time, stadium, closing spread and total | Hosted file (GitHub) | Snapshot to volume → Auto Loader |
| 2 | WeatherData (GitHub: ThompsonJamesBliss): `stadium_coordinates.csv` | Stadium latitude/longitude, roof type, field orientation, incl. closed and international venues | Static download (manual upload) | `COPY INTO` (SQL) |
| 3 | Open-Meteo Historical Weather API | Hourly temperature, precipitation, snow, wind, gusts | JSON API | Python API call → raw responses stored |

## Layout

```
notebooks/
  00_setup.py                      catalog, schemas, volumes
  01_bronze_nflverse_games.py      hosted file → Auto Loader
  02_bronze_weatherdata_stadiums.sql  static file → COPY INTO
  03_bronze_open_meteo_weather.py  JSON API → raw responses (runs after silver.dim_stadium)
  04_silver_dim_stadium.sql        stadium crosswalk + dim_stadium, with validation
  05_silver_weather_hourly.py      parse weather JSON → one row per stadium-hour (UTC), quarantine
  06_silver_fct_game.py            fct_game: typed, validated, kickoff → UTC, game-window weather, eligibility flags
  07_gold_metrics.sql              gold: analysis view (bucket definitions) + metric view (named metrics)
  90_test_metric_view.sql          early check that metric views work on Free Edition
scripts/
  fetch_open_meteo_local.py        fallback if the workspace can't reach the API
```

## Naming conventions

- **Catalog:** `nfl_weather`. **Schemas:** `bronze`, `silver`, `gold` (one per layer).
- **Bronze tables:** `<source>_<entity>_raw`, e.g. `nflverse_games_raw`. All columns are strings.
- **Silver tables:** `dim_<entity>` (one row per thing) and `fct_<event>` (one row per event), e.g. `dim_stadium`, `fct_game`. Rejected rows go to `<table>_quarantine`. Hand-curated reference data is `ref_<entity>`, e.g. `ref_stadium_override`.
- **Gold:** metric views `mv_<subject>`; metrics are `snake_case` and end in their unit or type (`_pct`, `_pts`, `_rate`, `_mph`).
- **Columns:** `snake_case`. Keys end in `_key` (surrogate) or `_id` (source natural key). Dates end in `_date`, timestamps in `_at` / `_utc`. Booleans start with `is_` / `has_` / `needs_`.
- **Metadata columns** start with `_`: `_source_file`, `_source_file_modified_at`, `_ingested_at`, `_source_system`, `_rescued_data`.

## Run order

`00_setup` → `01` and `02` (in parallel) → `04` → `03` → `05` → `06` → `07`. Orchestrated as one Lakeflow job (coming).

## Status

- [x] Setup + bronze notebooks
- [x] Silver: `dim_stadium` + stadium crosswalk
- [x] Silver: weather parsing (`fct_weather_hourly`), `fct_game` (typed, validated, quarantine, kickoff → UTC)
- [ ] Gold: metric views
- [ ] Job, dashboard, instructor access (grants)
- [ ] Paper notebook
