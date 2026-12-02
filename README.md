# fmi-weather-lakehouse

PySpark and Delta Lake pipeline over Finnish Meteorological Institute open weather data, run on Databricks.

Work in progress. The full README with an architecture diagram and the real numbers comes at the end of the core milestone.

## Local development

Requirements: Python 3.12–3.14 and Java 17, 21 or 25. The dev container uses Python 3.14 and Java 25. CI runs twice: on Python 3.14 with Java 25, and on Python 3.12 with Java 17, which is what Databricks serverless (environment v6) runs. Alternatively, open the repo in the dev container (`.devcontainer/`), which has both.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check . && ruff format --check .
pytest
```

The first Spark start downloads the Delta Lake JARs from Maven Central.

PySpark (with pandas and PyArrow) and delta-spark are in the `spark` extra, which `dev` includes. The base package has no Spark dependency: Databricks provides its own Spark and Delta, and ingest doesn't use Spark.

Pinned versions: PySpark 4.2.0 with delta-spark 4.4.1. PySpark 4.3 exists, but no delta-spark release supports it yet (4.4.x allows PySpark up to 4.2.0). Python 3.15 and Java 27 are not supported by Spark 4.2; a local test on Java 27 fails to start the JVM.

## Ingest

Ingest runs outside Spark and writes to `data/raw/` (git-ignored), recording each file in `data/raw/manifest.csv` with its source URL, row count and SHA-256.

```bash
python -m fmi_lakehouse.ingest.stations   # automatic weather stations (network 121)
python -m fmi_lakehouse.ingest.observations 2025-06            # one month, hourly, all of Finland
python -m fmi_lakehouse.ingest.observations 2016-01:2025-12    # a range; complete months are skipped
```

Each month is one request (the hourly query allows at most 744 hours) and is stored as gzipped raw XML (`multipointcoverage`). A month takes about 3–4 minutes to download and is about 17 MB of XML, or 2.2 MB gzipped. Pass `--force` to download complete months again.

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
    --stations data/raw/stations/network-121.csv --target data/delta/silver   # all months in bronze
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

The gap and stuck checks look back at each station's last hours in the previous month. Load months in order, and if an earlier month is reloaded or arrives late, re-run the month after it. Because the look-back is one month, two cases go unflagged: a station that was silent for a whole calendar month gets no `gap` flag when it returns, and in a stuck run that crosses a month boundary only the later month's hours are flagged. Across 44 months (5.8 M station-hours), 0.9 % of rows have at least one flag.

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
- Against the thesis's Nuuksio data, tmax and tmin are 99.9 % identical.

**Faulty values.** An hour with an out-of-range temperature (a `range:` flag) loses all three of its temperatures, because faulty readings come in pairs such as −60.1 / +40.0 where only one value is out of range. FMI's daily data leaves those hours out too. Out-of-range precipitation is also left out. Values flagged `consistency:`, `gap` or `stuck:` are kept: most temperature consistency flags are only 0.1–0.2 °C, and FMI keeps those hours.

**Coverage.** `minmax_hours` (hours with both a maximum and a minimum), `tavg_hours`, `precip_hours`, `tavg_18utc_hours` and `precip_18utc_hours` count the valid hours behind each value, out of 24. `hours_present` and `coverage_pct` count the station's hours in the mean-temperature window. Values are computed even from a few hours, so filter on the counts. Against FMI, tmax differs by under 0.1 °C on average once 19 or more hours are present, and by about 1.3 °C with 6–12 hours.

**Values as of 18:00 UTC.** FMI's windows for mean temperature (until 22:00 UTC) and precipitation (until 06:00 UTC the next day) run past 18:00 UTC, when the next day's maximum-temperature window starts. Used to predict that maximum, they contain part of what they predict. `tavg_18utc_c` and `precip_18utc_mm` are the same values over the 18–18 UTC window, and the feature table uses them. In a linear check, FMI's mean temperature improves next-day predictions (RMSE 3.090 → 2.938 °C) only through those overlapping hours: the 18 UTC version gives 3.089 °C.

**Precipitation codes.** FMI's daily data uses −1 for "no precipitation", which the thesis mapped to 0. The hourly data has one −1 in ten years, and it is mapped to 0 the same way. Stations without a rain gauge have `precip_mm` null.

Over 2016–2025 the table has 698,842 station-days from 211 stations. 97.7 % of them have all 24 hours, and 98.7 % have at least 20 hours of temperature in both windows. The first and last days (31 December 2015 and 1 January 2026) are partial, because the windows extend past the downloaded months.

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

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
