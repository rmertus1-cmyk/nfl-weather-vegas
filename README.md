# Does Vegas underestimate the weather?

I matched 5,300+ outdoor NFL games since 2000 with the actual weather during each game, then compared the final score to the closing over/under.

**Short answer: yes.** When it's windy, scoring drops a lot more than the betting line expects. The line adjusts for less than half of wind's real effect, and the gap hasn't closed over time.

![Dashboard](images/dashboard.png)

Built on Databricks Free Edition as part of my Master's in Information Management at the University of Maryland. There's also a React app on top of it, deployed as a Databricks App: [weather-vs-line-app](https://github.com/rmertus1-cmyk/weather-vs-line-app).

---

## What I found

| Wind during the game | Games | Avg points vs. the line | Went under |
|---|---|---|---|
| Calm (under 10 mph) | 4,002 | +1.07 | 49.2% |
| Breezy (10 to 15 mph) | 1,033 | -1.28 | 57.9% |
| Windy (15+ mph) | 298 | -1.47 | 56.1% |
| Dome (no weather) | 1,803 | +1.37 | 47.8% |

- **Wind priced in: 45.8%.** For every point wind takes off the scoreboard, the line only comes down by a little under half a point.
- **Calm games behave like dome games.** That's what you'd expect if the line is fair when weather doesn't matter, and it's why domes work as the comparison group.
- **The market hasn't caught up.** The line misses by about 2 points per 10 mph of wind in the 2000s, about 2.9 in the 2010s, and about 3.1 since 2020.
- **Rain matters too.** Rainy games came in about 2 points under the line. Snow games actually went over, but there are only 89 of them, so I treat that as a hint, not a finding.
- **Cleveland stands out.** Of the stadiums with 100+ games, the one in Cleveland (on Lake Erie) has the biggest miss: 1.78 points under on average across 215 games, with 59% going under.
- **Domes go the other way.** Ford Field, the Superdome and AT&T Stadium all average 2 to 4.5 points over the line. Dome games overall run slightly over (+1.37), close to calm outdoor games (+1.07), so the misses only open up once wind shows up.

Earlier research found the same thing for 1984 to 2004 ([Weather biases in the NFL totals market](https://doi.org/10.1080/09603100701335432), 2008). This project checks whether it still holds 20 years later, with hourly weather. It does.

**What this is not.** It's a correlation, not proof of cause. The wind comes from a weather model, not a sensor in the stadium. And it isn't betting advice.

---

## How it's built

```mermaid
flowchart LR
    A[nflverse games file<br/>hosted on GitHub] -->|Auto Loader| B1[(bronze games)]
    C[WeatherData stadium file<br/>static download] -->|COPY INTO| B2[(bronze stadiums)]
    B1 --> S1[(silver stadium table)]
    B2 --> S1
    S1 -->|where to ask for weather| D[Open-Meteo API<br/>hourly weather]
    D -->|Python API call| B3[(bronze weather)]
    B3 --> S2[(silver hourly weather)]
    B1 --> S3[(silver game table)]
    S1 --> S3
    S2 --> S3
    S3 --> G1[gold analysis view]
    G1 --> G2[gold metric view]
    G2 --> DB[AI/BI dashboard]
```

### Three sources, three ways in

| Source | What it gives | How it comes in | How it loads |
|---|---|---|---|
| nflverse games file | Every game since 1999: teams, scores, kickoff time, stadium, closing spread and over/under | Hosted file on GitHub, downloaded by the pipeline | Auto Loader |
| WeatherData stadium file | 59 stadiums with coordinates, roof type and field direction, including closed and international stadiums | Static file, downloaded once and uploaded | COPY INTO |
| Open-Meteo historical weather | Hourly temperature, rain, snow, wind and gusts for any location | JSON API, one call per stadium per season | Python API call, raw responses saved |

### Bronze, silver, gold

- **Bronze** keeps every source exactly as it arrived, all as text, with the file and load time on every row. If I find a bug later, I can rebuild everything from here.
- **Silver** is where the data gets cleaned and connected: a stadium table, an hourly weather table (2.9 million rows) and a game table with one row per game. Bad rows go to quarantine tables with a reason instead of being dropped.
- **Gold** is a Unity Catalog metric view. Every metric is defined once, with its formula, grain and owner, and the dashboard only reads from it.

### The app on top

A React front end and a FastAPI back end, deployed as a Databricks App. It reads the same gold metric view as the dashboard, so the numbers always match, and adds a wind slider and a game-by-game lookup with the hourly weather during each game. The browser never talks to Databricks directly: the API holds the credentials, sends parameters separately from the SQL, and runs as a read-only service principal. Code and setup: [weather-vs-line-app](https://github.com/rmertus1-cmyk/weather-vs-line-app).

### Runs on its own

One Lakeflow job runs all 8 steps in order on a weekly schedule. The stadium table has to come before the weather pull, because the pipeline can't ask for weather until it knows where each stadium is. Reruns only do new work: a second run skips everything already loaded.

---

## Problems I found in the data

Most of the work was figuring out what the data actually meant.

- **A London game tagged as Jacksonville.** One 2026 game played at Tottenham carries Jacksonville's stadium ID. A naive join would have pulled Florida weather for it, so stadium names are only matched from home games.
- **No kickoff times for 1999.** All 259 games that season are missing them. I flag them instead of guessing, because a wrong hour means wrong weather.
- **Kickoff times are always Eastern,** no matter where the game was played. They're converted to UTC with daylight saving handled. Get this wrong and every West Coast game pulls weather from 3 hours off.
- **Stadium names change constantly.** Tennessee's stadium has 4 names in the data, Jacksonville's 5. Everything joins on stadium ID instead.
- **Wrong roof values.** The Melbourne Cricket Ground, Stade de France and Munich are marked as domes but are open air.
- **My own bug.** A validation check caught a quoting mistake in my stadium lookup table on its first run.

### Checking my own numbers

nflverse records its own temperature and wind for most outdoor games, so I compared it with the weather data:

| Check | Result |
|---|---|
| Temperature correlation | 0.979 across 5,013 games (average difference 2.5 °F) |
| Wind correlation | 0.671 (weaker, see limitations) |
| 2008 NFC Championship at Lambeau | -1.3 °F from Open-Meteo vs. -1 °F reported |

---

## Limitations

- **Wind is the noisiest input.** Open-Meteo gives wind for a grid point up to about 5 miles from the stadium, at 10 meters up. Stadium walls and nearby water change it. That's why the wind buckets are wide and the top bucket is 15+ mph instead of splitting out 20+, which had only 48 games.
- **Small samples are noisy.** Snow games and some stadiums don't have enough games to say much.
- **The current season is partial,** and the weather archive runs about a week behind.

---

## Repo layout

```
notebooks/
  00_setup.py                         catalog, schemas, volumes
  01_bronze_nflverse_games.py         games file into bronze (Auto Loader)
  02_bronze_weatherdata_stadiums.sql  stadium file into bronze (COPY INTO)
  03_bronze_open_meteo_weather.py     weather API into bronze (raw JSON)
  04_silver_dim_stadium.sql           stadium crosswalk and checks
  05_silver_weather_hourly.py         weather JSON into one row per stadium per hour
  06_silver_fct_game.py               one row per game with weather and flags
  07_gold_metrics.sql                 analysis view and metric view
  90_test_metric_view.sql             early test that metric views work
  99_paper.py                         the write-up: every step and decision
scripts/
  fetch_open_meteo_local.py           backup weather pull if the workspace can't reach the API
```

## Naming

- One catalog for the project, with a bronze, silver and gold schema.
- Bronze tables are named source, entity, then "raw". Silver uses "dim" for things (stadiums) and "fct" for events (games, weather readings). Hand-checked lookup data starts with "ref". Rejected rows go to a matching "quarantine" table.
- Metric names end in their unit: pct, pts, mph.

## Running it

1. Run `00_setup` to create the catalog, schemas and volumes.
2. Download `stadium_coordinates.csv` from the WeatherData project and upload it to the landing volume's stadium folder.
3. Run the job, or the notebooks in this order: 01 and 02, then 04, 03, 05, 06, 07.

The games file and the weather are pulled automatically. Everything is safe to rerun.
