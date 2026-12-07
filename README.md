# fmi-weather-lakehouse

[![CI](https://github.com/MedalKing/fmi-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/MedalKing/fmi-weather-lakehouse/actions/workflows/ci.yml)

An automated data pipeline for ten years (2016–2025) of hourly weather observations from about 200 weather stations of the Finnish Meteorological Institute (FMI): over 200 million readings. It checks the readings for sensor errors, builds daily figures for every station, and scores next-day temperature predictions across Finland.

It scales up my master's thesis ([MedalKing/interpretability-regularization-weather](https://github.com/MedalKing/interpretability-regularization-weather)), which predicted tomorrow's highest temperature at one station, Espoo Nuuksio, from ready-made daily data.
- **Rebuild:** this project rebuilds those daily figures from the raw hourly data for every station, and verifies the rebuild against the thesis dataset.
- **Leak found and fixed:** it found that the thesis inputs partly overlapped the time period they predicted, and fixes that.
- **Where it runs:** the same code runs locally and in the cloud, where a monthly job on Databricks fetches each new month from FMI and updates every table.

Built with Python, PySpark, Delta Lake and Databricks (Lakeflow Jobs, Unity Catalog, Asset Bundles, MLflow), with dbt on top of the gold tables. The data moves through three layers: raw (bronze), cleaned (silver) and analysis-ready (gold). 182 automated tests run on every change.

```mermaid
flowchart LR
    fmi["FMI open data<br/>hourly"] -->|"new months only"| ingest
    subgraph job["Lakeflow job on Databricks, monthly"]
        ingest["ingest<br/>fetch last month"] --> vol["Unity Catalog volume<br/>raw files + checksums"]
        vol --> bronze["bronze<br/>every reading as delivered"] --> silver["silver<br/>one row per station-hour<br/>+ quality flags"]
        silver --> daily["gold_daily<br/>daily figures"]
        daily --> features["gold_features<br/>next-day prediction inputs"]
        features --> baselines["gold_baselines<br/>prediction error per station"]
        silver --> dq["gold_dq<br/>data quality per month"]
        baselines --> dbt["dbt<br/>summaries + data tests<br/>on the SQL warehouse"]
        dq --> dbt
    end
```

## What this demonstrates

- **Layered tables on real data:** bronze, silver and gold Delta tables built from 201 M raw values, with explicit schemas and enforced NOT NULL columns.
- **Re-runnable, incremental loads:** a run with nothing new changes nothing, not even table versions.
  - Checksums decide what to load.
  - Bronze replaces only one month's partition.
  - Silver `MERGE`s only the months whose inputs changed.
- **Spark where it fits:**
  - `mapInArrow` for XML parsing;
  - a long-to-wide pivot;
  - window functions per station over ten years;
  - broadcast joins;
  - `applyInPandas` for per-station models.
- **Databricks:** an Asset Bundle deploys an eight-task Lakeflow job on serverless compute that updates itself monthly, with Unity Catalog tables and volumes, and MLflow tracking.
- **dbt on top:** seven models and 91 data tests on the gold tables, run by the same job on a SQL warehouse ([below](#dbt-on-the-gold-tables)).
- **A Tableau dashboard:** monthly temperature anomalies by station and the data quality behind them, from a dbt model exported as CSV ([below](#dashboard)).
- **Decisions backed by measurement:**
  - the daily figures follow FMI's own definitions, which were found by comparison with FMI's data;
  - the thesis's input leak was measured and removed;
  - the quality checks were calibrated on the data.
- **Testing:** 182 tests, including a regression check against the thesis dataset. CI runs on the Python and Java versions that Databricks uses.

## Results: next-day temperature, station by station

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/baselines-map-dark.png">
  <img alt="Map of Finland with 166 of the 196 scored stations (those with coordinates) coloured by the linear model's prediction error: about 1.4 °C at sea and island stations in the south-west, rising to about 4 °C in northern Lapland" src="docs/images/baselines-map.png" width="520">
</picture>

For each station, two simple predictions of tomorrow's highest temperature were scored on the last 18 months of 2016–2025 (the thesis's test period):
- **"Same as today"** (persistence);
- **a linear model** on the thesis inputs.

The linear model is better at all 196 stations, by a median of 6.3 %. Its median prediction error (RMSE) is 2.63 °C, against 2.80 °C for persistence. The error rises from about 1.4 °C at sea and island stations in the south-west to about 4 °C in northern Lapland.

At Espoo Nuuksio, the thesis station:
- **Persistence** gives 2.65 °C, as in the thesis (2.64 °C).
- **The linear model** gives 2.45 °C, against 2.31 °C in the thesis, whose inputs overlapped the target.

[More on the baselines](docs/design-notes.md#gold-per-station-baselines). The map is drawn by [scripts/plot_baselines_map.py](scripts/plot_baselines_map.py).

## In numbers (2016–2025)

The job adds each new month; these figures are for the ten years 2016–2025.

| | |
|---|---|
| Stations | 211: 175 automatic weather stations in FMI's network 121, plus 36 other stations that report hourly |
| Raw data | 120 monthly files, about 2 GB of XML (252 MB gzipped), downloaded in about 7 hours |
| bronze | 201,043,056 values (station × hour × 12 parameters) |
| silver | 16,724,848 station-hours. 99.0 % of the expected hours are present, and 0.97 % have at least one quality flag |
| gold | 698,842 station-days, 688,432 prediction rows and 23,114 station-months of data-quality figures |
| Check against the thesis | On days with all 24 hours, the rebuilt daily maximum and minimum for Nuuksio match the thesis data exactly on 99.9 % of days, and are never more than 0.2 °C off |

**Medium data, on purpose.** About 200 M values fit on one machine, and DuckDB or Polars could handle them too. This is not "big data" and not a production system: it is sized to run for free. Spark still fits the shape of the work, which is parsing, pivoting, long per-station windows and incremental `MERGE`s in a scheduled job. More stations need no code changes. Extra parameters or 10-minute data would follow the same design ([what would change](docs/design-notes.md#scaling-up)).

## How it works

Each stage is a small, tested Python module with its own command. The [design notes](docs/design-notes.md) have the detail and the measurements behind each choice.

| Stage | What it does | Detail |
|---|---|---|
| Download | One request per month to FMI's open-data service, saved as gzipped XML with a manifest of URLs, row counts and checksums; complete months are skipped | [Ingest](docs/design-notes.md#ingest) |
| Upload | Copies new or changed files to a Unity Catalog volume, manifest last | [Upload](docs/design-notes.md#upload-to-databricks) |
| Bronze | Parses each month into one long Delta table, replacing only that month; every file is checked against its checksum | [Bronze](docs/design-notes.md#bronze) |
| Silver | One typed row per station-hour: duplicates removed, values pivoted, station details joined, quality flags added; only changed months are merged | [Silver](docs/design-notes.md#silver), [quality flags](docs/design-notes.md#data-quality-flags) |
| Gold: daily | Daily figures computed the way FMI computes its own (99.4 % identical to FMI's daily data) | [Daily](docs/design-notes.md#gold-daily-values-per-station) |
| Gold: features | Next-day prediction inputs per station, using only data known when the prediction is made | [Features](docs/design-notes.md#gold-next-day-temperature-features) |
| Gold: data quality | Coverage and quality-flag counts per station and month | [Data quality](docs/design-notes.md#gold-data-quality-per-station-and-month) |
| Gold: baselines | Persistence and linear regression per station, logged to MLflow on Databricks | [Baselines](docs/design-notes.md#gold-per-station-baselines) |
| dbt | Staging views and summary tables on the gold tables, with data tests and a freshness check, on a SQL warehouse | [dbt](docs/design-notes.md#dbt-on-the-gold-tables) |
| Check against the thesis | A test rebuilds the thesis station's daily data and compares it with the thesis dataset, within documented tolerances | [Nuuksio check](docs/design-notes.md#nuuksio-check-against-the-thesis) |

## Databricks job

The same code runs on Databricks Free Edition as a Lakeflow job with eight tasks on serverless compute, and keeps itself up to date.
- **Monthly update:** on the 3rd of each month, the first task fetches last month from FMI into a Unity Catalog volume. Bronze loads only the new file, silver merges only the changed months, the gold tables are rebuilt, and dbt builds and tests its models on top.
- **Deployment:** it's deployed from the repo with a Databricks Asset Bundle ([databricks.yml](databricks.yml), [resources/](resources/)). The package is built as a wheel, and each of the first seven tasks runs one of its commands; the eighth runs the dbt project.
- **Tables:** Unity Catalog managed Delta tables in `workspace.fmi_weather`, and the dbt models in `workspace.fmi_weather_dbt`.

```bash
databricks bundle deploy -t prod         # builds the wheel and deploys the scheduled job
databricks bundle run -t prod fmi_pipeline
```

![The full-load run in the Databricks job UI: bronze 15m 45s, silver 20m 21s, then gold_daily, gold_dq and gold_features in 20–24 s each, all succeeded](docs/images/databricks-job-run.png)

| Run | Time |
|---|---|
| Full load, 2016–2025 (the screenshot; the ingest, baselines and dbt tasks came later) | 36.9 min |
| First self-update: fetched and loaded the 11 months January–November 2026 | 49 min (38.7 of them downloading) |
| Nothing new, all seven tasks | 4.6 min (silver merges 0 of 131 months) |
| Nothing new, all eight tasks with dbt | 7.3 min, 1.4 of them dbt |

More in the [design notes](docs/design-notes.md#databricks-job).

## dbt on the gold tables

A small dbt project in [`dbt/`](dbt/) reads the four gold tables as sources and adds what's easier to say in SQL. It doesn't rebuild the PySpark pipeline.
- **Models:**
  - three staging views;
  - `station_monthly`: temperatures, precipitation, coverage and flags per station-month;
  - `station_month_anomaly`: each station-month's mean temperature against the station's own 2016–2025 mean for that calendar month, the extract for the [dashboard](#dashboard);
  - `station_dq_summary`: data quality per station over its whole period;
  - `baseline_error_by_band`: the next-day prediction error by latitude band, from 2.34 °C (median, linear model) south of 62° N to 3.37 °C north of 68° N.
- **Tests:** 91 data tests, generic and singular:
  - unique keys, relationships and ranges;
  - a day's minimum is never above its maximum;
  - within 2016–2025, each station's anomalies for a calendar month average to zero.
- **Freshness:** `dbt source freshness` warns when `gold_daily` is more than 35 days old, which means a monthly update is overdue, and fails after 65.
- **Where it runs:** the job's last task runs it on the Serverless Starter Warehouse. CI parses it without credentials.

```bash
pip install -r dbt/requirements.txt          # in its own virtual environment (see the design notes)
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com DATABRICKS_TOKEN=... \
       DBT_DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id>
cd dbt && dbt build --profiles-dir . && dbt source freshness --profiles-dir .
```

## Dashboard

**Tableau Public:** [FMI weather anomalies and data quality](https://public.tableau.com/app/profile/alexander.von.hertzen/viz/FMIweatheranomaliesanddataquality/FMIweatherdashboard)

![The Tableau dashboard: a map of Finland's weather stations coloured by monthly temperature anomaly, the median anomaly per month 2016–2026, and the share of quality-flagged hours per month](docs/images/tableau-dashboard.png)

The workbook is [`dashboard/fmi_weather_dashboard.twb`](dashboard/fmi_weather_dashboard.twb), generated by [`scripts/make_tableau_workbook.py`](scripts/make_tableau_workbook.py).

One page, two questions: how warm or cold was each month, and where; and how much of that rests on good data.
- **Map:** the 177 stations with coordinates, coloured by their median temperature anomaly over the chosen period.
- **Over time:** the median anomaly over stations per month, with a 12-month mean. Clicking a station shows its own.
- **Data quality:** the share of station-hours with a quality flag, and the station-months left out of the anomalies, per month.

**The anomaly** is a month's mean temperature minus the same station's mean for that calendar month over 2016–2025. That's a 10-year reference, not a 30-year climate normal, so it shows which months stood out within the decade, not a long-term trend. A month counts only if at least 20 of its days have a mean resting on at least 20 of 24 hours. That leaves out 494 of the 21,736 station-months of the mapped stations (2.3 %), 2016 to November 2026.

**What it shows,** among other things: January 2020 was the warmest month relative to the decade (median +5.4 °C over 163 stations), and February 2026 the coldest (−6.7 °C over 164). 0.97 % of the mapped stations' hours carry a quality flag, but two Lapland fell stations, Muonio Laukukero and Enontekiö Kilpisjärvi Saana, are above 8 %.

**How it's made:** the dbt model `station_month_anomaly` is exported to [`dashboard/station_month_anomaly.csv`](dashboard/station_month_anomaly.csv) (25,237 rows, 3.4 MB) by [`scripts/export_dashboard_extract.py`](scripts/export_dashboard_extract.py). It reads the model from Databricks, or runs the same dbt SQL in DuckDB on the local gold tables. The workbook is built in Tableau Public Desktop by the [build guide](docs/tableau-dashboard.md).

## Run it locally

You need Python 3.12–3.14 and Java 17, 21 or 25, or the dev container in `.devcontainer/`.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest -n 3                                        # three workers, each with its own Spark session
```

Then one month end to end. This downloads June 2025 (about 3–4 minutes) and builds the tables under `data/`. The baselines need more than a year of data, so they're left out here.

```bash
python -m fmi_lakehouse.ingest.stations
python -m fmi_lakehouse.ingest.observations 2025-06
python -m fmi_lakehouse.transforms.bronze          # data/raw -> data/delta/bronze
python -m fmi_lakehouse.transforms.silver          # -> data/delta/silver
python -m fmi_lakehouse.transforms.gold.daily      # -> data/delta/gold_daily
python -m fmi_lakehouse.transforms.gold.features   # -> data/delta/gold_features
python -m fmi_lakehouse.transforms.gold.dq         # -> data/delta/gold_dq
```

That gives 1,701,552 bronze values, 141,796 silver station-hours, 6,245 station-days, 5,412 prediction rows and 200 station-months. The transforms take about 2 minutes after the download. The [design notes](docs/design-notes.md#development) cover the dependencies, pinned versions and CI.

## How this was built

I built this with AI coding agents under my direction. [How this was built](docs/how-this-was-built.md) says who did what.

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
