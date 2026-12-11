-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Silver — `dim_stadium` (one row per nflverse stadium_id)
-- MAGIC
-- MAGIC Connects the games file (which stadium) to the stadium file (where it is), so the weather notebook knows which coordinates to ask for.
-- MAGIC
-- MAGIC **Grain:** one row per nflverse `stadium_id`. **Key:** `stadium_id` (natural key from nflverse).
-- MAGIC
-- MAGIC **Decisions:**
-- MAGIC 1. **Join on `stadium_id`, not the stadium name.** Names change with sponsors: Tennessee's stadium has 4 names in the data, Jacksonville's 5, Miami's 4. The ID stays the same.
-- MAGIC 2. **Match names using home games only.** Neutral-site games can carry the wrong ID. Example: `2026_05_PHI_JAX` was played at Tottenham in London but is tagged `JAX00` (Jacksonville). Matching on every name used under `JAX00` would have given Jacksonville London's coordinates.
-- MAGIC 3. **International games stay in the data but get no weather.** 13 stadium IDs are outside the US. Several also have wrong roof values in nflverse (Melbourne Cricket Ground, Stade de France and Munich are marked `dome` but are open-air), and Munich appears under two IDs (`GER00`, `MUN01`). They're under 1% of games, and travel and neutral crowds confound them anyway.
-- MAGIC 4. **Exceptions are hand-curated in `ref_stadium_override`** (one row per exception, each with a reason and source) instead of fuzzy name matching. 7 name mismatches, 3 stadiums missing from the coordinates file, 13 international IDs. A new stadium ID that matches nothing fails the job instead of silently getting no weather.
-- MAGIC 5. **Whether a game needs weather is decided per game later, from nflverse's `roof`** (`outdoors` / `open` = yes; `dome` / `closed` = no). Here, a stadium `needs_weather` if it hosted at least one open-air game.
-- MAGIC
-- MAGIC **Alternative considered:** fuzzy string matching (e.g. Levenshtein distance) on stadium names. **Tradeoff:** it would catch "Alamo Dome" vs "Alamodome" automatically, but it could also confidently match "Memorial Stadium" in Champaign to the wrong Memorial Stadium, and nobody would notice. With 10 real exceptions, a reviewed table is cheaper and auditable.
-- MAGIC
-- MAGIC **Docs followed:** [Databricks tables](https://docs.databricks.com/aws/en/tables/) · [Constraints](https://docs.databricks.com/aws/en/tables/constraints) · [Schema enforcement](https://docs.databricks.com/aws/en/tables/schema-enforcement)
-- MAGIC
-- MAGIC > ✏️ TODO (Rab): put these decisions in your own words for the paper; screenshot the validation outputs at the bottom.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Hand-curated exceptions (`ref_stadium_override`)
-- MAGIC Rebuilt on every run so the table always matches this notebook (the notebook is the source of truth, and Git shows who changed what).

-- COMMAND ----------

CREATE OR REPLACE TABLE nfl_weather.silver.ref_stadium_override (
  stadium_id               STRING NOT NULL COMMENT 'nflverse stadium_id this exception applies to',
  resolution               STRING NOT NULL COMMENT 'international | name_override | manual_coordinates',
  weatherdata_stadium_name STRING          COMMENT 'For name_override: the StadiumName to use from the coordinates file',
  manual_latitude          DOUBLE          COMMENT 'For manual_coordinates: hand-entered latitude (null for domes: no weather needed)',
  manual_longitude         DOUBLE          COMMENT 'For manual_coordinates: hand-entered longitude',
  manual_roof_type         STRING          COMMENT 'For manual_coordinates: Indoor | Outdoor',
  reason                   STRING NOT NULL COMMENT 'Why this exception exists',
  source_ref               STRING          COMMENT 'Where the value came from'
)
COMMENT 'Hand-reviewed exceptions for matching nflverse stadium_ids to the WeatherData coordinates file.';

INSERT INTO nfl_weather.silver.ref_stadium_override VALUES
  -- Name mismatches: same stadium, different name in the two sources
  ('OAK00', 'name_override', 'Oakland Coliseum',             NULL, NULL, NULL, 'nflverse uses sponsor names (McAfee, O.co, RingCentral Coliseum)', 'manual review'),
  ('STL00', 'name_override', "The Dome at America's Center", NULL, NULL, NULL, "nflverse: Dome at America's Center / Edward Jones Dome / TWA Dome", 'manual review'),  -- double quotes: in Spark SQL '' is NOT an escaped quote
  ('LAX97', 'name_override', 'Dignity Health Sports Park',   NULL, NULL, NULL, 'nflverse uses the older name StubHub Center', 'manual review'),
  ('CHI99', 'name_override', 'Memorial Stadium',             NULL, NULL, NULL, 'Bears 2002 season in Champaign, IL; coordinates file row has HomeTeam = CHI', 'manual review'),
  ('BRG00', 'name_override', 'Tiger Stadium',                NULL, NULL, NULL, 'Saints 2005 (Hurricane Katrina) home games at LSU; nflverse name is Tiger Stadium (LSU)', 'manual review'),
  ('SAN00', 'name_override', 'Alamodome',                    NULL, NULL, NULL, 'Spelling: nflverse "Alamo Dome"', 'manual review'),
  ('JAX00', 'name_override', 'TIAA Bank Field',              NULL, NULL, NULL, 'nflverse uses TIAA Bank Stadium / EverBank / Alltel; exact match would otherwise hit Tottenham via a mis-tagged London game', 'manual review'),
  -- Missing from the coordinates file
  ('CIN99', 'manual_coordinates', NULL, 39.09667, -84.50833, 'Outdoor', 'Cinergy Field (Riverfront Stadium), Bengals 1999; not in coordinates file', 'Wikipedia: Riverfront Stadium infobox'),
  ('MIN00', 'manual_coordinates', NULL, NULL, NULL, 'Indoor', 'Hubert H. Humphrey Metrodome; dome, so no weather needed', 'n/a'),
  ('SEA98', 'manual_coordinates', NULL, NULL, NULL, 'Indoor', 'Seattle Kingdome, 1999 season; dome, so no weather needed', 'n/a'),
  -- International venues: kept in the data, excluded from weather metrics
  ('LON00', 'international', NULL, NULL, NULL, NULL, 'Wembley Stadium, London', 'scope decision'),
  ('LON01', 'international', NULL, NULL, NULL, NULL, 'Twickenham Stadium, London', 'scope decision'),
  ('LON02', 'international', NULL, NULL, NULL, NULL, 'Tottenham Hotspur Stadium, London', 'scope decision'),
  ('MEX00', 'international', NULL, NULL, NULL, NULL, 'Estadio Azteca, Mexico City', 'scope decision'),
  ('GER00', 'international', NULL, NULL, NULL, NULL, 'Allianz Arena, Munich (same venue as MUN01)', 'scope decision'),
  ('MUN01', 'international', NULL, NULL, NULL, NULL, 'FC Bayern Munich Stadium = Allianz Arena (duplicate ID of GER00); nflverse roof = dome is wrong', 'scope decision'),
  ('FRA00', 'international', NULL, NULL, NULL, NULL, 'Deutsche Bank Park, Frankfurt', 'scope decision'),
  ('SAO00', 'international', NULL, NULL, NULL, NULL, 'Arena Corinthians, Sao Paulo', 'scope decision'),
  ('RIO00', 'international', NULL, NULL, NULL, NULL, 'Maracana Stadium, Rio de Janeiro', 'scope decision'),
  ('MEL00', 'international', NULL, NULL, NULL, NULL, 'Melbourne Cricket Ground; nflverse roof = dome is wrong (open-air)', 'scope decision'),
  ('PAR00', 'international', NULL, NULL, NULL, NULL, 'Stade de France, Paris; nflverse roof = dome is wrong (open-air)', 'scope decision'),
  ('MAD01', 'international', NULL, NULL, NULL, NULL, 'Santiago Bernabeu, Madrid', 'scope decision'),
  ('BUF01', 'international', NULL, NULL, NULL, NULL, 'Rogers Centre, Toronto (Bills Toronto series); dome', 'scope decision');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · Build `dim_stadium`
-- MAGIC Explicit schema with constraints. `NOT NULL` and `CHECK` are enforced on write: a bad row fails the insert instead of landing silently. The primary key is informational (documents the grain; not enforced).

-- COMMAND ----------

CREATE OR REPLACE TABLE nfl_weather.silver.dim_stadium (
  stadium_id               STRING  NOT NULL COMMENT 'nflverse stadium_id (natural key)',
  stadium_name             STRING  NOT NULL COMMENT 'Most recent name used for home games at this stadium',
  latitude                 DOUBLE           COMMENT 'Stadium latitude (null for domes without coordinates and international venues)',
  longitude                DOUBLE           COMMENT 'Stadium longitude',
  coordinates_source       STRING  NOT NULL COMMENT 'weatherdata_exact_name | weatherdata_name_override | manual | not_needed_dome | none',
  weatherdata_stadium_name STRING           COMMENT 'Matched StadiumName in the coordinates file',
  weatherdata_roof_type    STRING           COMMENT 'Indoor | Outdoor | Retractable from the coordinates file (reference only; per-game roof comes from nflverse)',
  is_international         BOOLEAN NOT NULL COMMENT 'Outside the US; excluded from weather metrics',
  needs_weather            BOOLEAN NOT NULL COMMENT 'Hosted at least one played open-air game (roof outdoors/open) and is not international',
  first_game_date          DATE             COMMENT 'First game at this stadium in nflverse',
  last_game_date           DATE             COMMENT 'Last game (scheduled or played) at this stadium',
  game_count               INT              COMMENT 'Games at this stadium, scheduled and played',
  first_weather_season     INT              COMMENT 'First season with a played open-air game (weather pull starts here)',
  last_weather_season      INT              COMMENT 'Last season with a played open-air game',
  _built_at                TIMESTAMP        COMMENT 'When this table was rebuilt',
  CONSTRAINT pk_dim_stadium PRIMARY KEY (stadium_id)
)
COMMENT 'One row per nflverse stadium_id with coordinates for the weather pull. Built from bronze games + bronze stadium coordinates + ref_stadium_override.';

ALTER TABLE nfl_weather.silver.dim_stadium ADD CONSTRAINT valid_latitude  CHECK (latitude  IS NULL OR latitude  BETWEEN -90  AND 90);
ALTER TABLE nfl_weather.silver.dim_stadium ADD CONSTRAINT valid_longitude CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180);
ALTER TABLE nfl_weather.silver.dim_stadium ADD CONSTRAINT weather_needs_coordinates CHECK (NOT needs_weather OR (latitude IS NOT NULL AND longitude IS NOT NULL));

-- COMMAND ----------

INSERT INTO nfl_weather.silver.dim_stadium
WITH games AS (                       -- latest bronze snapshot of each game
  SELECT stadium_id, stadium, location, roof, total,
         CAST(season AS INT) AS season, CAST(gameday AS DATE) AS game_date
  FROM nfl_weather.bronze.nflverse_games_raw
  QUALIFY ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY _source_file_modified_at DESC, _ingested_at DESC) = 1
),
coords AS (                           -- shared stadiums appear once per home team with identical coordinates: collapse to one row per name
  SELECT StadiumName,
         MAX(TRY_CAST(Latitude  AS DOUBLE)) AS latitude,
         MAX(TRY_CAST(Longitude AS DOUBLE)) AS longitude,
         MAX(RoofType)                      AS roof_type
  FROM nfl_weather.bronze.weatherdata_stadiums_raw
  GROUP BY StadiumName
),
home_names AS (                       -- names used for HOME games only (see decision 2)
  SELECT DISTINCT stadium_id, stadium FROM games WHERE location = 'Home'
),
exact_match AS (
  SELECT h.stadium_id, MIN(c.StadiumName) AS weatherdata_stadium_name
  FROM home_names h JOIN coords c ON h.stadium = c.StadiumName
  GROUP BY h.stadium_id
),
per_stadium AS (
  SELECT stadium_id,
         MAX_BY(stadium, CASE WHEN location = 'Home' THEN game_date END) AS latest_home_name,
         MAX_BY(stadium, game_date)                                       AS latest_any_name,
         MIN(game_date) AS first_game_date,
         MAX(game_date) AS last_game_date,
         COUNT(*)       AS game_count,
         MIN(CASE WHEN roof IN ('outdoors', 'open') AND total IS NOT NULL THEN season END) AS first_weather_season,
         MAX(CASE WHEN roof IN ('outdoors', 'open') AND total IS NOT NULL THEN season END) AS last_weather_season
  FROM games
  GROUP BY stadium_id
),
resolved AS (
  SELECT p.*,
         o.resolution,
         COALESCE(o.weatherdata_stadium_name, CASE WHEN o.stadium_id IS NULL THEN e.weatherdata_stadium_name END) AS wd_name,
         o.manual_latitude, o.manual_longitude, o.manual_roof_type
  FROM per_stadium p
  LEFT JOIN nfl_weather.silver.ref_stadium_override o ON p.stadium_id = o.stadium_id
  LEFT JOIN exact_match e ON p.stadium_id = e.stadium_id
)
SELECT
  r.stadium_id,
  COALESCE(r.latest_home_name, r.latest_any_name)                              AS stadium_name,
  COALESCE(c.latitude,  r.manual_latitude)                                     AS latitude,
  COALESCE(c.longitude, r.manual_longitude)                                    AS longitude,
  CASE WHEN r.resolution = 'name_override'      THEN 'weatherdata_name_override'
       WHEN r.resolution = 'manual_coordinates' AND r.manual_latitude IS NOT NULL THEN 'manual'
       WHEN r.resolution = 'manual_coordinates' THEN 'not_needed_dome'
       WHEN c.StadiumName IS NOT NULL           THEN 'weatherdata_exact_name'
       ELSE 'none' END                                                         AS coordinates_source,
  c.StadiumName                                                                AS weatherdata_stadium_name,
  COALESCE(c.roof_type, r.manual_roof_type)                                    AS weatherdata_roof_type,
  COALESCE(r.resolution = 'international', FALSE)                              AS is_international,
  (r.first_weather_season IS NOT NULL AND COALESCE(r.resolution, '') <> 'international') AS needs_weather,
  r.first_game_date, r.last_game_date, CAST(r.game_count AS INT),
  r.first_weather_season, r.last_weather_season,
  current_timestamp()                                                          AS _built_at
FROM resolved r
LEFT JOIN coords c ON r.wd_name = c.StadiumName;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Validation
-- MAGIC Each check either passes silently or **fails the notebook** (`assert_true` raises an error), which fails the job. Bad stadium data stops the pipeline instead of quietly producing weather-less games.

-- COMMAND ----------

-- Every stadium_id in the games data has exactly one row in dim_stadium (none lost, none duplicated)
SELECT assert_true(
  (SELECT COUNT(DISTINCT stadium_id) FROM nfl_weather.bronze.nflverse_games_raw)
  = (SELECT COUNT(*) FROM nfl_weather.silver.dim_stadium)
  AND (SELECT COUNT(*) FROM nfl_weather.silver.dim_stadium)
  = (SELECT COUNT(DISTINCT stadium_id) FROM nfl_weather.silver.dim_stadium),
  'dim_stadium row count does not match distinct stadium_ids in games'
) AS check_one_row_per_stadium;

-- COMMAND ----------

-- No US stadium is left unresolved: a NEW stadium_id with no match must be reviewed and added to ref_stadium_override
SELECT assert_true(COUNT(*) = 0,
  CONCAT('Unresolved stadium_ids, add them to ref_stadium_override: ', COALESCE(ARRAY_JOIN(COLLECT_LIST(stadium_id), ', '), '')))
  AS check_all_resolved
FROM nfl_weather.silver.dim_stadium
WHERE coordinates_source = 'none' AND NOT is_international;

-- COMMAND ----------

-- Every override row points at something real (catches typos in the hand-curated table)
SELECT assert_true(COUNT(*) = 0, 'ref_stadium_override has a stadium_id or StadiumName that does not exist') AS check_overrides_valid
FROM nfl_weather.silver.ref_stadium_override o
LEFT JOIN nfl_weather.silver.dim_stadium d ON o.stadium_id = d.stadium_id
WHERE d.stadium_id IS NULL
   OR (o.resolution = 'name_override' AND d.weatherdata_stadium_name IS NULL);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Evidence for the paper

-- COMMAND ----------

-- How each stadium got its coordinates
SELECT coordinates_source, is_international, needs_weather, COUNT(*) AS stadiums, SUM(game_count) AS games
FROM nfl_weather.silver.dim_stadium
GROUP BY ALL
ORDER BY stadiums DESC;

-- COMMAND ----------

-- The mis-tagged neutral-site games: stadium name doesn't match the home stadium's name for that ID.
-- dim_stadium is protected (decision 2); fct_game will flag these games.
WITH g AS (
  SELECT game_id, stadium_id, stadium, location
  FROM nfl_weather.bronze.nflverse_games_raw
  QUALIFY ROW_NUMBER() OVER (PARTITION BY game_id ORDER BY _source_file_modified_at DESC) = 1
)
SELECT g.game_id, g.stadium_id, d.stadium_name AS home_stadium_for_this_id, g.stadium AS stadium_on_game_row
FROM g JOIN nfl_weather.silver.dim_stadium d USING (stadium_id)
WHERE g.location = 'Neutral'
  AND NOT d.is_international
  AND g.stadium NOT IN (SELECT DISTINCT stadium FROM g g2 WHERE g2.stadium_id = g.stadium_id AND g2.location = 'Home');

-- COMMAND ----------

SELECT * FROM nfl_weather.silver.dim_stadium ORDER BY needs_weather DESC, game_count DESC;
