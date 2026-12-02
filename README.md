# fmi-weather-lakehouse

A PySpark and Delta Lake pipeline over ten years (2016–2025) of hourly observations from all of the Finnish Meteorological Institute's automatic weather stations. It builds bronze, silver and gold tables. The same tested code runs locally and as a scheduled Lakeflow job on Databricks Free Edition.

It grew out of a master's thesis ([MedalKing/interpretability-regularization-weather](https://github.com/MedalKing/interpretability-regularization-weather)) that predicted the next day's highest temperature at one station, Espoo Nuuksio, from daily data. This pipeline rebuilds that daily data from hourly observations for every station, checks the rebuild against the thesis data, and produces the same kind of inputs for all of them.

```mermaid
flowchart LR
    fmi["FMI open data<br/>WFS, hourly"] -->|"ingest, 1 request per month<br/>(outside Databricks)"| raw["data/raw<br/>gzipped XML + manifest"]
    raw -->|"upload, only new or changed files"| vol["Unity Catalog volume<br/>workspace.fmi_weather.raw"]
    subgraph job["Lakeflow job on serverless (monthly)"]
        bronze["bronze<br/>long: station, hour, parameter, value"] --> silver["silver<br/>one row per station-hour<br/>+ QC flags"]
        silver --> daily["gold_daily<br/>FMI's daily values"]
        daily --> features["gold_features<br/>next-day tmax inputs"]
        features --> baselines["gold_baselines<br/>RMSE per station"]
        silver --> dq["gold_dq<br/>coverage and flags per month"]
    end
    vol --> bronze
```

## In numbers (2016–2025)

| | |
|---|---|
| Stations | 211 (175 of FMI's network 121 of automatic weather stations, plus 36 others that report hourly) |
| Raw data | 120 monthly files, about 2 GB of XML (252 MB gzipped), downloaded in about 7 hours |
| bronze | 201,043,056 values (station × hour × parameter, 12 parameters) |
| silver | 16,724,848 station-hours. 0.97 % have at least one quality flag, and 99.0 % of the expected hours are present |
| gold | 698,842 station-days, 688,432 feature rows (one per station-day with a next day), 23,114 station-months of data-quality summary |
| Baselines | 196 stations scored. A linear model beats persistence at every station, by a median of 6 % (RMSE 2.63 against 2.80 °C) |
| Databricks job | 36.9 min for the full load, 3.3 min for a run with nothing new |
| Check against the thesis | On days with all 24 hours, Nuuksio's rebuilt daily maximum and minimum are identical to the thesis data on 99.9 % of days, and never more than 0.2 °C off |

**Medium data, on purpose.** This is not big data, and it isn't a production system. About 200 M values fit on one machine, and DuckDB or Polars could handle them too. It's sized so it runs for free. Spark earns its place through the shape of the work:
- parsing XML into long rows;
- pivoting long to wide;
- window functions per station over ten years;
- incremental `MERGE` into partitioned Delta tables, kept current by a scheduled job.

More stations need no code changes. Extra parameters or 10-minute data follow the same design, but need code changes:
- the parameter list;
- the stored query and request size;
- the on-the-hour filter;
- the 24-hour day.

## Local development

Requirements: Python 3.12–3.14 and Java 17, 21 or 25. Alternatively, open the repo in the dev container (`.devcontainer/`), which has Python 3.14 and Java 25.

CI runs two jobs side by side on a self-hosted runner, each with three pytest workers:
- Python 3.14 with Java 25, plus the lint;
- Python 3.12 with Java 17, the versions Databricks serverless runs.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check . && ruff format --check .
pytest            # or pytest -n 3: three workers, each with its own Spark session
```

The first Spark start downloads the Delta Lake JARs from Maven Central.

PySpark (with pandas and PyArrow) and delta-spark are in the `spark` extra, which `dev` includes. The base package has no Spark dependency: Databricks provides its own Spark and Delta, and ingest doesn't use Spark.

Pinned versions: PySpark 4.2.0 with delta-spark 4.4.1. PySpark 4.3 exists, but no delta-spark release supports it yet (4.4.x allows PySpark up to 4.2.0). Python 3.15 and Java 27 are not supported by Spark 4.2; a local test on Java 27 fails to start the JVM.

## Quickstart: one month end to end

With the dev install above, this downloads one month (about 3–4 minutes) and builds every table from it locally under `data/`:

```bash
python -m fmi_lakehouse.ingest.stations
python -m fmi_lakehouse.ingest.observations 2025-06
python -m fmi_lakehouse.transforms.bronze          # data/raw -> data/delta/bronze
python -m fmi_lakehouse.transforms.silver          # -> data/delta/silver
python -m fmi_lakehouse.transforms.gold.daily      # -> data/delta/gold_daily
python -m fmi_lakehouse.transforms.gold.features   # -> data/delta/gold_features
python -m fmi_lakehouse.transforms.gold.dq         # -> data/delta/gold_dq
```

June 2025 gives 1,701,552 bronze values, 141,796 silver station-hours, 6,245 station-days, 5,412 feature rows and 200 station-months. The transforms take about 2 minutes after the download. Each transform also has a console script (`fmi-bronze`, `fmi-silver`, …), which is how the Databricks job runs them.

## Ingest

Ingest runs outside Spark and writes to `data/raw/` (git-ignored), recording each file in `data/raw/manifest.csv` with its source URL, row count and SHA-256.

```bash
python -m fmi_lakehouse.ingest.stations   # automatic weather stations (network 121)
python -m fmi_lakehouse.ingest.observations 2025-06            # one month, hourly, all of Finland
python -m fmi_lakehouse.ingest.observations 2016-01:2025-12    # a range; complete months are skipped
```

Each month is one request (the hourly query allows at most 744 hours) and is stored as gzipped raw XML (`multipointcoverage`). A month takes about 3–4 minutes to download and is about 17 MB of XML, or 2.2 MB gzipped. Pass `--force` to download complete months again.

## Upload to Databricks

Ingest runs outside Databricks. The raw files and the manifest are then uploaded to a Unity Catalog volume, `/Volumes/workspace/fmi_weather/raw`, keeping the same layout as `data/raw/`, so the job on Databricks can read them.

```bash
pip install -e '.[databricks]'
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=...   # or DATABRICKS_CONFIG_PROFILE
python -m fmi_lakehouse.ingest.upload --raw data/raw --create    # --create: make the schema and volume if missing
python -m fmi_lakehouse.ingest.upload --raw data/raw --dry-run   # list what would be uploaded
```

- **Incremental.** The volume's own `manifest.csv` records what's already there. A file is uploaded only if that manifest has no row with the same path and SHA-256, so a re-run uploads nothing.
- **Manifest last.** The manifest is uploaded after every file it lists. If an upload fails part-way, the volume's manifest still describes only files that are there, and the next run uploads the rest.
- **Local files are checked first.** Each local file is checked against its manifest checksum before upload.
- **Credentials** come from the environment or a Databricks CLI profile, never from the repo.

The first upload of all 123 files (120 months, the station list as XML and CSV, and the manifest; 252 MB) took 51 s. A re-run uploaded nothing and took 4 s.

## Bronze

Bronze turns each raw month into rows of one long Delta table, `fmisid, ts_utc, parameter, value`, plus the source month, file, URL and checksum and the load time. The schema is explicit, and the table is partitioned by `year, month`. Values are kept as FMI sent them, except that `NaN` becomes null. Nothing is deduplicated or filtered at this stage.

```bash
python -m fmi_lakehouse.transforms.bronze --raw data/raw --target data/delta/bronze                  # all months in the manifest
python -m fmi_lakehouse.transforms.bronze --raw data/raw --target data/delta/bronze --months 2025-06  # one month
```

Each month is written with `replaceWhere` on its own partition rather than appended. Reloading a month, for example after a re-download, replaces only that month, so the load is idempotent. `year` and `month` come from each row's timestamp, so Delta rejects a file that contains hours from another month. A month whose file checksum is already in the table is skipped unless `--force` is given. Before parsing, every file is checked against the manifest's SHA-256.

The XML is parsed in Python (`fmi_lakehouse.coverage`) inside `mapInArrow`. One month is about 1.7 M rows: it loads in about 30 s locally and takes about 3 MB as Delta.

## Silver

Silver has one row per station and hour. Each of the 12 parameters gets its own typed column, named with its unit (for example `air_temp_avg_c`, `precip_mm` and `present_weather_code`), and the station's name, coordinates, region and WMO code are added.

```bash
python -m fmi_lakehouse.transforms.silver --bronze data/delta/bronze \
    --stations data/raw/stations/network-121.csv --target data/delta/silver   # months whose inputs changed
```

For each month, silver:
- keeps only on-the-hour rows;
- deduplicates on `(fmisid, ts_utc, parameter)` with a window function;
- pivots to wide with an explicit parameter list;
- joins the station list with a broadcast join.

Stations that report data but aren't in network 121 are kept, with `in_station_list = false`.

The result is compared with what silver already holds for that month. Only new rows, changed rows (detected by `row_hash`) and removed station-hours go into a `MERGE` on `(fmisid, ts_utc)`. If nothing changed, no `MERGE` runs, so re-running a month leaves the table, its files and its version history unchanged. June 2025 has 141,796 station-hours and takes about 3 MB as Delta.

The station list has no elevation, because `fmi::ef::stations` doesn't provide it.

### Data-quality flags

Silver flags suspect values and keeps them: no row is removed. `hours_since_previous` gives the time since the station's previous row. `qc_flags` lists every check the row fails, for example `["range:air_temp_avg_c", "gap"]`; an empty list means the row passed every check.

| Flag | Rule |
|---|---|
| `range:<column>` | Outside physical limits, or outside Finland's records plus a margin (FMI weather records; the sources are cited in `quality.py`) |
| `consistency:air_temp`, `consistency:wind_speed` | The hour's minimum is above its mean, or its mean is above its maximum |
| `gap` | More than one hour since the station's previous row |
| `stuck:<column>` | The same value for 6 or more consecutive hours (12 for humidity). Calm wind and humidity of 95 % or more are exempt |

The gap and stuck checks look back at each station's last hours in the previous month. Load months in order, and if an earlier month is reloaded or arrives late, re-run the month after it. Because the look-back is one month, two cases go unflagged: a station that was silent for a whole calendar month gets no `gap` flag when it returns, and in a stuck run that crosses a month boundary only the later month's hours are flagged. Across all ten years (16.7 M station-hours), 0.97 % of rows have at least one flag. The most common are stuck humidity (62,548 rows), stuck temperature (51,448), stuck pressure (21,005) and gaps (19,855).

## Gold: daily values per station

`gold_daily` has one row per station and day, with the day's highest and lowest temperature, mean temperature and precipitation total. They are computed from the hourly values the same way as FMI's own daily statistics, which the thesis used. The table is rebuilt in full from silver in about 20 s.

```bash
python -m fmi_lakehouse.transforms.gold.daily --silver data/delta/silver --target data/delta/gold_daily
```

**FMI's days.** FMI doesn't use one day boundary for everything. Comparing every candidate window with FMI's daily data showed which window it uses for each value:

| Value | From the hourly values | Window for day D (UTC) | Agreement with FMI (all stations, 2024) |
|---|---|---|---|
| `tmax_c`, `tmin_c` | highest maximum, lowest minimum | D−1 18:00 to D 18:00 | 99.4 % identical |
| `tavg_c` | mean of the hourly means | D−1 22:00 to D 22:00 | mean difference 0.11 °C |
| `precip_mm` | sum | D 06:00 to D+1 06:00 | mean difference 0.04 mm |

- No window reproduces FMI's daily mean exactly (FMI probably computes it from other data), so `tavg_c` uses the closest one.
- Finnish calendar days, the first choice, differ from FMI by 0.20 / 0.34 / 0.26 °C and 1.06 mm.
- Against the thesis's Nuuksio data, tmax and tmin are 99.9 % identical on days with all 24 hours.

**Faulty values.** An hour with an out-of-range temperature (a `range:` flag) loses all three of its temperatures, because faulty readings come in pairs such as −60.1 / +40.0 where only one value is out of range. FMI's daily data leaves those hours out too. Out-of-range precipitation is also left out. Values flagged `consistency:`, `gap` or `stuck:` are kept: most temperature consistency flags are only 0.1–0.2 °C, and FMI keeps those hours.

**Coverage.** `minmax_hours` (hours with both a maximum and a minimum), `tavg_hours`, `precip_hours`, `tavg_18utc_hours` and `precip_18utc_hours` count the valid hours behind each value, out of 24. `hours_present` and `coverage_pct` count the station's hours in the mean-temperature window. Values are computed even from a few hours, so filter on the counts. Against FMI, tmax differs by under 0.1 °C on average once 19 or more hours are present, and by about 1.3 °C with 6–12 hours.

**Values as of 18:00 UTC.** FMI's windows for mean temperature (until 22:00 UTC) and precipitation (until 06:00 UTC the next day) run past 18:00 UTC, when the next day's maximum-temperature window starts. Used to predict that maximum, they contain part of what they predict. `tavg_18utc_c` and `precip_18utc_mm` are the same values over the 18–18 UTC window, and the feature table uses them. In a linear check, FMI's mean temperature improves next-day predictions (RMSE 3.090 → 2.938 °C) only through those overlapping hours: the 18 UTC version gives 3.089 °C.

**Precipitation codes.** FMI's daily data uses −1 for "no precipitation", which the thesis mapped to 0. The hourly data has one −1 in ten years, and it is mapped to 0 the same way. Stations without a rain gauge have `precip_mm` null.

Over 2016–2025 the table has 698,842 station-days from 211 stations. 97.7 % of them have all 24 hours, and 98.7 % have at least 20 hours of temperature in both windows. The first and last days (31 December 2015 and 1 January 2026) are partial, because the windows extend past the downloaded months.

## Gold: next-day temperature features

`gold_features` holds the thesis inputs for every station. The thesis predicted the next day's highest temperature at one station, Espoo Nuuksio, from four same-day values (lowest, mean and highest temperature, and precipitation) and the day of the year. Each row is a station and day, and the target `tmax_next_c` is the next day's highest temperature: FMI's value, from 18:00 UTC that day to 18:00 UTC the next. The table is rebuilt in full from `gold_daily` in about 20 s.

```bash
python -m fmi_lakehouse.transforms.gold.features --daily data/delta/gold_daily --target data/delta/gold_features
```

- **Inputs are what is known at 18:00 UTC, when the target's window starts. This deviates from the thesis.**
  - `tmin_c` and `tmax_c` are FMI's values.
  - `tavg_c` and `precip_mm` are taken over the same 18–18 UTC window, not FMI's windows. The thesis used FMI's daily values, whose mean-temperature and precipitation windows extend 4 and 12 hours into the target's window.
  - That overlap made the thesis inputs look better than they are. In a linear check (fit on training, score on validation, using the 405,190 rows with precipitation in both windows), FMI's mean temperature lowers the RMSE from 3.090 to 2.938 °C, but the 18 UTC version only to 3.089 °C. For Nuuksio, the thesis inputs give 2.459 °C and these give 2.599 °C.
  - Results on this table are therefore not directly comparable with the thesis's. The [Nuuksio check](#nuuksio-check-against-the-thesis) compares the daily values themselves, from `gold_daily`.
- **Thesis inputs:** `tmin_c`, `tavg_c`, `tmax_c`, `precip_mm`, and the day of the year as `dayofyear_sin` and `dayofyear_cos`, from (day − 1) / 365.25 as in the thesis.
- **Added inputs:** the highest temperature 1 and 2 days back, the mean temperature 1 day back, the 3- and 7-day mean temperature, the 7-day mean of the daily highs, and the 7-day precipitation total.
  - Which lags and windows to use is a judgment call; this is a small, conventional set.
  - In a linear check they barely help: RMSE 2.973 → 2.967 °C for all stations, and 2.602 → 2.599 °C for Nuuksio. This check uses the 18 UTC inputs without precipitation, so stations without a rain gauge count, and the rows that have every lag. That's why its baseline differs from the check above. Predicting that tomorrow's high equals today's gives 3.108 °C.
- **Lags and windows count calendar days, not rows,** and are computed per station. If a day is missing, its lag is null; a 7-day mean needs all 7 days. A gap can't make an older day look like yesterday, and one station's days never leak into another's.
- **Only well-covered days are used:** each daily value counts only when at least 20 of its 24 hours are valid. Against FMI's daily data, tmax is within 0.1 °C on average from 19 hours up, but off by 0.3 °C at 16–18 hours. A row needs all three temperatures for its own day and the highest temperature for the next day. Precipitation can be null: about 40 % of the rows have none, mostly from stations without a rain gauge.
- **Split:** the thesis split its rows in time order, 70 / 15 / 15 %. For 2016-01-01 to 2025-12-30 that gives fixed dates, which every station uses:
  - train: up to 2022-12-30;
  - validation: 2022-12-31 to 2024-06-29;
  - test: from 2024-06-30.

  The split is kept on its merits as well: a split in time is what a real forecast faces, and validation and test each span 18 months, so every season is in both.

The table has 688,432 rows from 207 stations: 473,665 for training, 107,933 for validation and 106,834 for testing. 172 stations have at least 3,000 rows. Espoo Nuuksio has 3,638 rows, against 3,652 in the thesis. The missing days are below the coverage limit or have gaps (see the [Nuuksio check](#nuuksio-check-against-the-thesis)).

## Gold: data quality per station and month

`gold_dq` has one row per station and month. Each row gives the hours expected and present, the coverage, the hours with temperature and with precipitation, the hours with any QC flag, and a count for each flag (for example `range_air_temp_avg_c`, `gap`, `stuck_rel_humidity_avg_pct`). Every month from a station's first month in silver to its last has a row, so a month in which the station sent nothing shows as 0 % coverage rather than being absent. Silences before a station's first month or after its last aren't counted, because nothing in the data says the station was expected to report then. The table is rebuilt in full from silver in about 25 s.

```bash
python -m fmi_lakehouse.transforms.gold.dq --silver data/delta/silver --target data/delta/gold_dq
```

**2016–2025 in numbers:**
- 23,114 station-months from 211 stations. Overall they have 99.0 % of their hours, and the 175 network-121 stations that sent data have 99.1 %.
- 155 stations in network 121 report in all 120 months. 99 station-months are completely silent.
- **Lowest coverage** (network-121 stations with at least 5 years of data): island and lighthouse stations such as Kokkola Santahaka and Liperi Tuiskavanluoto (both 82.9 %, with 19 silent months).
- **Most flags** (stations with at least a year of data): fell-top stations such as Muonio Laukukero (8.9 % of hours flagged) and Enontekiö Kilpisjärvi Saana (8.6 %). The median such station has 0.7 % of its hours flagged.

## Gold: per-station baselines

`gold_baselines` scores two simple predictions of the next day's highest temperature at each station on the test split (from 2024-06-30), "the thesis baseline at scale":
- **Persistence:** tomorrow's high equals today's.
- **Linear regression** (ordinary least squares) on the thesis inputs from `gold_features`: lowest, mean and highest temperature, and the day of the year. It's fitted per station on the training split only.
  - Precipitation is added for stations that report it on at least 95 % of their training days (103 of 196).
  - Neither model needs tuning, so the validation split isn't used.
  - A station needs a year of training days and 90 test days to be scored.

```bash
python -m fmi_lakehouse.transforms.gold.baselines --features data/delta/gold_features --target data/delta/gold_baselines
```

On Databricks the job's `gold_baselines` task also logs each build as an MLflow run, with the summary metrics, the settings, and the per-station table as a CSV. Locally that's skipped unless MLflow is installed.

| | Persistence RMSE | Linear RMSE | Skill (share of persistence's error removed) |
|---|---|---|---|
| Median over 196 stations | 2.80 °C | 2.63 °C | 6.3 % (4.5–9.6 %) |
| Easiest: sea and island stations, e.g. Parainen Utö | 1.54 °C | 1.43 °C | 6.7 % |
| Hardest: northern Lapland, e.g. Utsjoki Kevo | 4.15 °C | 3.95 °C | 4.9 % |
| Espoo Nuuksio (the thesis station) | 2.65 °C | 2.45 °C | 7.7 % |
| Espoo Nuuksio in the thesis | 2.64 °C | 2.31 °C | |

**Comparison with the thesis.**
- **Persistence:** it uses only the daily high, which matches FMI's, so it agrees with the thesis.
- **Linear model:** it scores worse than in the thesis (2.45 against 2.31 °C). That's expected: the thesis's mean temperature and precipitation overlapped the target's time window, and these inputs don't (see the feature table section).
- **Sanity check against the thesis data:** a linear model on the thesis data itself reproduces its 2.31 °C (see the Nuuksio check).

## Nuuksio check against the thesis

`tests/test_nuuksio.py` rebuilds Espoo Nuuksio's daily values from its hourly data and compares them with the thesis dataset (`nuuksio_daily_clean.csv`, 3,653 days of FMI's daily values), column by column, over 2016–2025. Both are committed as fixtures, so the check runs in CI. Its tolerances are the differences found:

| Value | Within 0.05 °C / mm | Mean difference | Largest difference |
|---|---|---|---|
| `tmax_c` | 99.5 % of days (99.9 % with all 24 hours) | 0.006 °C | 11.7 °C (0.1 °C with all 24 hours) |
| `tmin_c` | 99.9 % (99.9 %) | 0.003 °C | 8.4 °C (0.2 °C) |
| `tavg_c` | 35 % (`tavg_c` has two decimals, the thesis one) | 0.10 °C | 3.3 °C (0.7 °C) |
| `precip_mm` | 78 % | 0.03 mm | 5.2 mm (0.3 mm) |

Where the differences come from:
- **Days with missing hours.** Every difference in tmax or tmin above 0.2 °C is on such a day, and FMI's daily values for those days come from data the hourly download doesn't have. On 2024-05-15, for example, the hourly data has 4 hours and FMI's maximum is 23.5 °C, against 11.8 °C from those 4 hours. On 2020-09-24 the hourly data has 8 hours without any values, so `gold_daily` has the day but no values for it. A few other days lack a single value: `tavg_c` on 2024-05-15, and `precip_mm` on 2023-05-13, 2023-05-14 and 2024-05-15.
- **Small differences on complete days.** On days with all 24 hours, FMI's extremes are still 0.1–0.2 °C apart from the hourly ones on 6 days.
- **FMI's own checks or corrections.** On a few days FMI's daily value can't have come from the hourly values at all. On 2022-05-03 and 2022-09-02 its maximum is below the hourly maximum, by 0.3 and 0.6 °C. On 2016-06-15 its minimum is 0.2 °C above the hourly minimum. Missing hours or finer data can't explain that, so FMI's daily product must also reflect its own quality checks or corrections made between the two downloads (February and December 2026).
- **The mean temperature.** FMI's daily mean isn't the mean of the hourly means in any window (see the gold daily section), so it agrees only to about 0.1 °C.
- **Rounding in precipitation sums.** These differ by 0.1–0.3 mm. The thesis mapped FMI's codes −1 ("none") and 0 ("under 0.1 mm") to 0.0, and the hourly sums give 0.0 on those days as well.

**Baselines.** On the thesis's test split (2024-06-30 onwards), the thesis data gives a persistence RMSE of 2.645 °C and a linear RMSE of 2.315 °C, matching the thesis's 2.64 and 2.31. The rebuilt daily values give 2.651 and 2.337 °C. The test checks both.

**The feature table.** Over the thesis period it has 3,638 Nuuksio rows, against 3,652. The 14 missing rows are the days below the 20-hour coverage limit, or the day before one. Its mean temperature and precipitation are taken as of 18:00 UTC (see the feature table section), so they deliberately differ from the thesis, and a linear model on them scores about 2.45 °C on the same test split.

## Databricks job

The same code runs on Databricks Free Edition as one Lakeflow job with six tasks on serverless compute. It's deployed from the repo with a Databricks Asset Bundle (`databricks.yml`, `resources/`): the package is built as a wheel, and each task runs one of its commands (`fmi-bronze`, `fmi-silver`, `fmi-gold-daily`, `fmi-gold-dq`, `fmi-gold-features`, `fmi-gold-baselines`).

```
bronze → silver ─┬→ gold_daily → gold_features → gold_baselines
                 └→ gold_dq
```

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=...   # or a CLI profile
databricks bundle deploy                                   # builds the wheel (uv) and deploys the job
databricks bundle run fmi_pipeline                         # months=changed (default)
databricks bundle run fmi_pipeline --params months=all     # re-merge every month in silver
```

- **Tables** are Unity Catalog managed Delta tables in `workspace.fmi_weather` (`bronze`, `silver`, `gold_daily`, `gold_features`, `gold_dq`, `gold_baselines`). The raw files are read from the volume `/Volumes/workspace/fmi_weather/raw` (see "Upload to Databricks"). The catalog, schema and volume are bundle variables.
- **Incremental runs.**
  - Bronze skips months whose file is already loaded.
  - Silver merges only the months whose inputs changed since it last merged them, plus the month after each, because the quality flags look back one month. A month's inputs are its bronze source file and the station list, and their checksums are recorded per month in `silver_sources`.
  - The gold tables are rebuilt.
  - So a run after one new month merges about two months in silver, not 120.
- **Schedule:** monthly, on the 3rd at 06:00 Helsinki time, after the new month has been downloaded and uploaded. The bundle's development target pauses the schedule.

The screenshot is of the full load, which ran before the `gold_baselines` task was added.

![The full-load run in the Databricks job UI: bronze 15m 45s, silver 20m 21s, then gold_daily, gold_dq and gold_features in 20–24 s each, all succeeded](docs/images/databricks-job-run.png)

**The full load on Free Edition** (2016–2025):

| Task | Time | Rows |
|---|---|---|
| bronze | 15.8 min | 201,043,056 |
| silver | 20.4 min | 16,724,848 station-hours |
| gold_daily | 0.4 min | 698,842 station-days |
| gold_dq | 0.4 min | 23,114 station-months |
| gold_features | 0.3 min | 688,432 rows |
| **whole job** | **36.9 min** | |

Two months (2025-06 and 2025-07) were loaded by a test run just before, so bronze and silver did 118 months in this run; the counts are the tables' totals. Every count equals the local build's. On serverless, bronze took about 8 s per month, against about 30 s locally.

**Re-runs.** A run with nothing new takes 3.3 min: bronze checks the 120 checksums in 2.2 min, silver finds 0 of 120 months to merge, and the gold tables are rebuilt in under half a minute each. The first run after `silver_sources` was introduced had no checksums recorded yet. It re-checked all 120 months, found no changes in any of them, and recorded them, taking 18.3 min once.

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
