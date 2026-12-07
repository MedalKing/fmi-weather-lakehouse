# Design notes

The detail behind the [README](../README.md): how each stage works, the choices made and the measurements behind them. Commands assume the dev install from the README.

## Ingest

Ingest runs outside Spark and writes to `data/raw/` (git-ignored), recording each file in `data/raw/manifest.csv` with its source URL, row count and SHA-256.

```bash
python -m fmi_lakehouse.ingest.stations   # automatic weather stations (network 121)
python -m fmi_lakehouse.ingest.observations 2025-06            # one month, hourly, all of Finland
python -m fmi_lakehouse.ingest.observations 2016-01:2025-12    # a range; complete months are skipped
```

Each month is one request (the hourly query allows at most 744 hours) and is stored as gzipped raw XML (`multipointcoverage`). A month takes about 3–4 minutes to download and is about 17 MB of XML, or 2.2 MB gzipped. Pass `--force` to download complete months again.

## Upload to Databricks

The ten years of history were downloaded locally, and the raw files and the manifest then uploaded to a Unity Catalog volume, `/Volumes/workspace/fmi_weather/raw`, keeping the same layout as `data/raw/`, so the job on Databricks can read them. From then on the job's own `ingest` task adds each new month the same way (see [Databricks job](#databricks-job)); a new station list is still uploaded from here.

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
| `range:<column>` | Outside physical limits, or outside Finland's records plus a margin (FMI weather records; the sources are cited in [quality.py](../src/fmi_lakehouse/transforms/quality.py)) |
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
  - In a linear check they barely help: RMSE 2.973 → 2.967 °C for all stations, and 2.602 → 2.599 °C for Nuuksio. This check uses the 18 UTC inputs without precipitation, so stations without a rain gauge count, and the rows that have every lag. That's why its baseline differs from the check above. Predicting that tomorrow's high equals today's gives 3.108 °C in this check: pooled over all stations, on the validation split, unlike the per-station test-split RMSEs in the baselines section.
- **Lags and windows count calendar days, not rows,** and are computed per station. If a day is missing, its lag is null; a 7-day mean needs all 7 days. A gap can't make an older day look like yesterday, and one station's days never leak into another's.
- **Only well-covered days are used:** each daily value counts only when at least 20 of its 24 hours are valid. Against FMI's daily data, tmax is within 0.1 °C on average from 19 hours up, but off by 0.3 °C at 16–18 hours. A row needs all three temperatures for its own day and the highest temperature for the next day. Precipitation can be null: about 40 % of the rows have none, mostly from stations without a rain gauge.
- **Split:** the thesis split its rows in time order, 70 / 15 / 15 %. For 2016-01-01 to 2025-12-30 that gives fixed dates, which every station uses:
  - train: up to 2022-12-30;
  - validation: 2022-12-31 to 2024-06-29;
  - test: 2024-06-30 to 2025-12-30.

  The split is kept on its merits as well: a split in time is what a real forecast faces, and validation and test each span 18 months, so every season is in both. Days after 2025-12-30, which the monthly job keeps adding, are in a fourth split, `recent`, so the test set and the results on it don't change as data arrives.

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

`gold_baselines` scores two simple predictions of the next day's highest temperature at each station on the test split (2024-06-30 to 2025-12-30), running the thesis's baselines across every station:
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
- **Linear model:** it scores worse than in the thesis (2.45 against 2.31 °C). That's expected: the thesis's mean temperature and precipitation overlapped the target's time window, and these inputs don't (see [Gold: next-day temperature features](#gold-next-day-temperature-features)).
- **Sanity check against the thesis data:** a linear model on the thesis data itself reproduces its 2.31 °C (see the [Nuuksio check](#nuuksio-check-against-the-thesis)).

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
- **The mean temperature.** FMI's daily mean isn't the mean of the hourly means in any window (see [Gold: daily values per station](#gold-daily-values-per-station)), so it agrees only to about 0.1 °C.
- **Rounding in precipitation sums.** These differ by 0.1–0.3 mm. The thesis mapped FMI's codes −1 ("none") and 0 ("under 0.1 mm") to 0.0, and the hourly sums give 0.0 on those days as well.

**Baselines.** On the thesis's test split (2024-06-30 onwards), the thesis data gives a persistence RMSE of 2.645 °C and a linear RMSE of 2.315 °C, matching the thesis's 2.64 and 2.31. The rebuilt daily values give 2.651 and 2.337 °C. The test checks both.

**The feature table.** Over the thesis period it has 3,638 Nuuksio rows, against 3,652. The 14 missing rows are the days below the 20-hour coverage limit, or the day before one. Its mean temperature and precipitation are taken as of 18:00 UTC (see [Gold: next-day temperature features](#gold-next-day-temperature-features)), so they deliberately differ from the thesis, and a linear model on them scores about 2.45 °C on the same test split.

## dbt on the gold tables

`dbt/` is a small dbt project (dbt-core 1.12.7, dbt-databricks 1.13.1) on top of the gold tables. It reads `gold_daily`, `gold_features`, `gold_dq` and `gold_baselines` as sources, and writes its models to their own schema, `workspace.fmi_weather_dbt`, next to the pipeline's tables. The PySpark pipeline stays the single place where the data is computed. dbt only summarises and checks what it produced.

| Model | Type | What it adds |
|---|---|---|
| `stg_fmi__daily` | view | Whether each daily value rests on at least 20 of 24 hours, the limit `gold_features` uses |
| `stg_fmi__dq` | view | The month as a date; silent months marked |
| `stg_fmi__baselines` | view | A latitude band per station |
| `station_monthly` | table | Per station-month: mean and extreme temperatures from the well-covered days, a precipitation total when every day has one, and the month's coverage and flagged share. Over 2016 to November 2026 (131 months), 25,237 rows from 213 stations, 109 of them silent months |
| `station_dq_summary` | table | Per station over its whole period: coverage, silent months, months below 90 %, flagged share |
| `baseline_error_by_band` | table | Median RMSE of persistence and the linear model, and skill, by latitude band |
| `station_month_anomaly` | table | Per station-month: the mean temperature against the station's own 2016–2025 mean for that calendar month, with hours present and flagged. The extract for the Tableau dashboard ([below](#dashboard-extract)) |

**Latitude bands, not regions.** FMI's `region` is the municipality: 115 values for 196 scored stations, and null for the 30 stations outside the station list. That's too fine to compare by. Latitude bands show the gradient from the south coast to Lapland:

| Band | Stations | Persistence RMSE (median) | Linear RMSE (median) | Skill (median) |
|---|---|---|---|---|
| below 62° N | 70 | 2.50 °C | 2.34 °C | 6.6 % |
| 62–64° N | 37 | 2.88 °C | 2.71 °C | 6.2 % |
| 64–66° N | 21 | 3.06 °C | 2.87 °C | 6.3 % |
| 66–68° N | 22 | 3.49 °C | 3.28 °C | 6.0 % |
| 68° N and above | 16 | 3.57 °C | 3.37 °C | 5.4 % |
| no coordinates | 30 | 2.80 °C | 2.65 °C | 6.4 % |

**Tests.** 91 data tests in `dbt build`:
- **Generic:** unique keys, `not_null`, `accepted_values` (the feature split, the latitude bands), `relationships` between models, and ranges (hours 0–24, months 1–12, percentages 0–100, RMSE ≥ 0).
  - The multi-column unique key and the range test are two small generic tests in `dbt/tests/generic`, so the project has no package dependency.
- **Singular:**
  - a day's minimum temperature is never above its maximum;
  - a month never has more hours present than expected;
  - a station-month never has more days than the calendar month, and a silent month has none;
  - a month has an anomaly exactly when it's reliable and has at least 5 reference months;
  - within the reference years, a station's anomalies for one calendar month average to zero (within 0.01 °C, the rounding of the monthly means).
- **Warn-only:** the linear model's RMSE is not above persistence's at any station. That's true at all 196 stations today, but it's a finding about the data, not a rule. A station where it stops holding is worth a look, not a broken build.
- **Freshness**, a separate command (`dbt source freshness`): `gold_daily` warns once its last day is more than 35 days old and errors after 65. The job runs on the 3rd of each month and brings it up to the 1st, so between runs it is at most 33 days old. A warning means a monthly update is overdue, and an error means about two are. The check runs wherever dbt runs: at the end of the job, and in any manual run. If the job itself stops, the job's own failure is the signal.

**Cross-check.** Restricted to 2016–2025, `stg_fmi__dq` reproduces the figures in [Gold: data quality per station and month](#gold-data-quality-per-station-and-month):
- 99.0 % of hours present over 23,114 station-months, 99 of them silent;
- Kokkola Santahaka and Liperi Tuiskavanluoto at 82.9 % with 19 silent months each.

**Running it:**
- **In the job:** the `dbt_build` task runs `dbt build` and then `dbt source freshness` after `gold_baselines` and `gold_dq`.
  - It runs on the Serverless Starter Warehouse, which the bundle looks up by name, so no warehouse ID is in the repo.
  - Databricks writes the dbt profile for that warehouse.
  - In the first prod run with it (2026-12-03), `dbt build` passed 83 of 83 (6 models, 77 tests) in 29 s, freshness passed, and the task took 1.4 min including its environment.
- **Locally:** `dbt/profiles.yml` reads only environment variables (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DBT_DATABRICKS_HTTP_PATH`). Against the same warehouse, `dbt build` took 31 s.
- **Separate environment:** dbt is installed from `dbt/requirements.txt`, apart from the package's extras. dbt-databricks 1.13.1 requires `databricks-sdk<0.158` (the package pins 0.167.0) and `dbt-core<1.12.8`. The job gives the dbt task its own environment for the same reason.

```bash
python -m venv .venv-dbt && . .venv-dbt/bin/activate
pip install -r dbt/requirements.txt
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=... \
       DBT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id>
cd dbt
dbt build --profiles-dir .
dbt source freshness --profiles-dir .
```

**The bundle's sync excludes.** The bundle used to exclude `tests/**` from the workspace copy. The CLI matches that pattern at any depth, even with a leading `/`, so it also dropped `dbt/tests`, and the first dbt task failed on the missing generic tests. The excludes now name what's in the root `tests/` (`tests/*.py`, `tests/fixtures/**`) instead of the folder.

### Dashboard extract

`station_month_anomaly` feeds the [Tableau dashboard](tableau-dashboard.md), as a CSV written by `scripts/export_dashboard_extract.py`.
- **The anomaly:** a month's mean temperature (over its days with a well-covered mean) minus the station's mean for the same calendar month over the reference years.
  - **Reference:** 2016–2025, the dbt vars `anomaly_reference_first_year` and `_last_year`. Ten years is all the data has; it's not a 30-year normal, and the months being compared are part of it.
  - **A reliable month** has at least 20 days with a well-covered mean (`anomaly_min_days`). An anomaly needs at least 5 reliable reference months (`anomaly_min_reference_years`).
  - From 2016 to November 2026, that gives anomalies for 24,512 of 25,237 station-months, at 200 of 213 stations. Of the 725 without one, 109 are silent, 336 have too few well-covered days, and 280 lack reference months.
- **Hours, not only percentages:** the model carries `hours_expected`, `hours_present` and `hours_flagged`, so the dashboard weights its shares by hours. Over 2016–2025, that gives 0.97 % of the hours flagged and 99.0 % present, as in silver.
- **Coordinates:** from `gold_daily`, constant per station. The 36 stations outside FMI's station list have none and are in the band `unknown`. The dashboard leaves them out, so the map and the charts show the same 177 stations.
- **Two sources, one SQL:** with `--source databricks`, the script reads the table that `dbt build` wrote. With `--source local`, it reads the gold Delta tables with delta-rs, renders every dbt model's Jinja (`ref`, `source`, `var` and `config`, all the models use) and runs them as DuckDB views. With `--check`, it also runs the singular tests. On the 2016–2025 local tables it reproduces the Databricks figures above: 23,114 station-months, 99 silent, 99.0 % of hours present, and the same RMSE medians by band.
- **First export (2026-12-07):** from Databricks, after `dbt build` passed 98 of 98 (7 models, 91 tests) into a dev schema: 25,237 rows (3.4 MB), 2016-01 to 2026-11.
  - The workspace first refused to start the warehouse (`DENY_NEW_AND_EXISTING_RESOURCES`, reason `INACTIVE`). Signing in to the workspace UI reactivated it.
  - Before that, the local export had passed the six singular tests. Its 23,114 rows match the Databricks export's 2016–2025 rows exactly, apart from ±0.01 °C rounding in a few means and anomalies.

## Databricks job

**Self-updating.** The job's first task, `ingest` (`python -m fmi_lakehouse.ingest.monthly`), runs on Databricks, where FMI's service is reachable.
- **What it fetches:** every complete month that the volume's manifest doesn't list yet, normally just last month.
- **How it uploads:** with the same incremental upload as the local path, manifest last, each month as soon as it's downloaded, so a catch-up that fails part way keeps the months it finished.
- **What it checks:** a month counts only once FMI has data up to its last hour (every month of 2016–2025 does). Otherwise the run fails before uploading anything, and the next run tries again, rather than keeping a month FMI is still filling in.
- **Why it reads the manifest:** the job's local disk starts empty on every run, so the volume's manifest, not local files, decides what's missing.
- **What it leaves alone:** the station list isn't refreshed automatically. A new list changes every month's silver input and would re-merge all of them, so it's a deliberate step (`ingest.stations`, then the upload).
- **Targets:** the `prod` target deploys the job with its schedule live. The `dev` target is in development mode, with the schedule paused.
- **First run (2026-12-02):** it caught up on 11 months (2026-01 to 2026-11).
  - ingest downloaded them in 38.7 min; bronze loaded only those 11 files; silver merged 11 of 131 months.
  - The next run found nothing new and took 4.6 min, and the baselines were unchanged, as intended.
  - The ingest task has its own environment with the Databricks SDK. In the shared environment, the SDK pulled in a newer protobuf, which broke the preinstalled MLflow that the baselines task uses.

The same code runs on Databricks Free Edition as one Lakeflow job with eight tasks on serverless compute. It's deployed from the repo with a Databricks Asset Bundle (`databricks.yml`, `resources/`): the package is built as a wheel, and each of the first seven tasks runs one of its commands (`fmi-ingest-monthly`, `fmi-bronze`, `fmi-silver`, `fmi-gold-daily`, `fmi-gold-dq`, `fmi-gold-features`, `fmi-gold-baselines`). The last task runs the dbt project ([dbt on the gold tables](#dbt-on-the-gold-tables)).

```
ingest → bronze → silver ─┬→ gold_daily → gold_features → gold_baselines ─┬→ dbt_build
                          └→ gold_dq ─────────────────────────────────────┘
```

```bash
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=...   # or a CLI profile
databricks bundle deploy -t prod                           # builds the wheel (uv) and deploys the job
databricks bundle run -t prod fmi_pipeline                 # months=changed (default)
databricks bundle run -t prod fmi_pipeline --params months=all   # re-merge every month in silver
```

- **Tables** are Unity Catalog managed Delta tables in `workspace.fmi_weather` (`bronze`, `silver`, `gold_daily`, `gold_features`, `gold_dq`, `gold_baselines`). The dbt models are in `workspace.fmi_weather_dbt`. The raw files are read from the volume `/Volumes/workspace/fmi_weather/raw` (see [Upload to Databricks](#upload-to-databricks)). The catalog, schema and volume are bundle variables.
- **Incremental runs.**
  - Bronze skips months whose file is already loaded.
  - Silver merges only the months whose inputs changed since it last merged them, plus the month after each, because the quality flags look back one month. A month's inputs are its bronze source file and the station list, and their checksums are recorded per month in `silver_sources`.
  - The gold tables are rebuilt.
  - So a run after one new month merges about two months in silver, not 120.
- **Schedule:** monthly, on the 3rd at 06:00 Helsinki time; the ingest task fetches the month that just ended. Live in the `prod` target, paused in `dev`.

The screenshot is of the full load, which ran before the `ingest`, `gold_baselines` and `dbt_build` tasks were added.

![The full-load run in the Databricks job UI: bronze 15m 45s, silver 20m 21s, then gold_daily, gold_dq and gold_features in 20–24 s each, all succeeded](images/databricks-job-run.png)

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

**Re-runs.** Before the baselines task was added, a run with nothing new took 3.3 min; with it, 5.6 min; with the ingest task too and 131 months, 4.6 min; with the dbt task too, 7.3 min, of which dbt took 1.4 min and bronze 3.2 (serverless timings vary by a minute or so). In the 3.3-minute run: bronze checks the 120 checksums in 2.2 min, silver finds 0 of 120 months to merge, and the gold tables are rebuilt in under half a minute each. The first run after `silver_sources` was introduced had no checksums recorded yet. It re-checked all 120 months, found no changes in any of them, and recorded them, taking 18.3 min once.

## Scaling up

More stations need no code changes: ingest asks for all of Finland, and the station list is a table. Extra parameters or 10-minute data follow the same design but need code changes:
- **The parameter list:** `observations.PARAMETERS` and silver's `MEASURES`, which must match.
- **The stored query and request size:** 10-minute data has six times as many rows per month, so a month would need several requests.
- **The on-the-hour filter in silver:** it drops rows that aren't on the hour.
- **The 24-hour day:** in gold daily, `HOURS_PER_DAY` and the hour counts.

## Development

- **Dependencies:**
  - PySpark (with pandas and PyArrow) and delta-spark are in the `spark` extra, which `dev` includes.
  - The base package has no Spark dependency: Databricks provides its own Spark and Delta, and ingest doesn't use Spark.
  - The Databricks SDK, used by the upload, is in the `databricks` extra.
- **Pinned versions:**
  - PySpark 4.2.0 with delta-spark 4.4.1. PySpark 4.3 exists, but no delta-spark release supports it yet: 4.4.x allows PySpark up to 4.2.0.
  - pandas stays below 3, because `pyspark.pandas` 4.2 doesn't import with pandas 3.1 (SPARK-61360).
  - Spark 4.2 doesn't support Python 3.15 or Java 27; a local test on Java 27 fails to start the JVM.
- **First start:** Spark downloads the Delta Lake JARs from Maven Central.
- **CI:** two jobs run side by side on GitHub-hosted runners, each with three pytest workers:
  - Python 3.14 with Java 25, plus the lint (`ruff check`, `ruff format --check`);
  - Python 3.12 with Java 17, the versions Databricks serverless runs.
- **dbt:** pinned in `dbt/requirements.txt`, not in `pyproject.toml` (see [dbt on the gold tables](#dbt-on-the-gold-tables)). A third CI job runs `dbt parse` with `--warn-error` and `dbt ls`, with placeholder credentials. `dbt compile` isn't in CI: it opens a warehouse connection, and with a placeholder host it hangs.
- **Console scripts:** each transform also has one (`fmi-bronze`, `fmi-silver`, …), and the Databricks job runs them as wheel tasks.

