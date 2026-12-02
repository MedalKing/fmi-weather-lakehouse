# fmi-weather-lakehouse

[![CI](https://github.com/MedalKing/fmi-weather-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/MedalKing/fmi-weather-lakehouse/actions/workflows/ci.yml)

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

## What this demonstrates

- **Lakehouse layers on real data:** bronze, silver and gold Delta tables built from 201 M raw values, with explicit schemas and NOT NULL constraints.
- **Re-runnable, incremental loads:**
  - checksums decide what to load;
  - bronze replaces only one month's partition;
  - silver `MERGE`s only the months whose inputs changed.

  A run with nothing new changes nothing, not even table versions.
- **Spark where it fits:**
  - `mapInArrow` for XML parsing;
  - a long-to-wide pivot;
  - window functions per station over ten years;
  - broadcast joins;
  - `applyInPandas` for per-station models.
- **Databricks:** an Asset Bundle deploys a six-task Lakeflow job on serverless, with Unity Catalog tables and volumes and MLflow tracking. The job has run the full ten years.
- **Decisions backed by measurement:**
  - the daily windows were matched to FMI's own data;
  - a leak in the original thesis inputs was found and removed;
  - the quality flags were calibrated on the data.
- **Testing:**
  - 175 tests, including a regression check against the thesis dataset;
  - CI on the Python and Java versions Databricks serverless runs.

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

## How it works

Each stage is a small, tested Python module with a command-line entry point. The [design notes](docs/design-notes.md) have the full detail and the measurements behind each choice.

| Stage | What it does | Notes |
|---|---|---|
| Ingest | One WFS request per month to FMI, stored as gzipped XML with a manifest (URL, rows, SHA-256); complete months are skipped | [Ingest](docs/design-notes.md#ingest) |
| Upload | Copies new or changed files to a Unity Catalog volume, manifest last | [Upload](docs/design-notes.md#upload-to-databricks) |
| Bronze | Parses each month into a long Delta table (`mapInArrow`), replacing only that month's partition; checksums are checked against the manifest | [Bronze](docs/design-notes.md#bronze) |
| Silver | One typed row per station-hour: dedupe, pivot, station join, quality flags; `MERGE`s only the months whose inputs changed | [Silver](docs/design-notes.md#silver), [quality flags](docs/design-notes.md#data-quality-flags) |
| Gold: daily | Daily values computed over FMI's own windows, which were found by measurement (99.4 % identical to FMI's daily data) | [Daily](docs/design-notes.md#gold-daily-values-per-station) |
| Gold: features | Next-day high-temperature inputs per station, using only data known when the forecast is made. This deliberately deviates from the thesis, whose inputs overlapped the target | [Features](docs/design-notes.md#gold-next-day-temperature-features) |
| Gold: data quality | Coverage and flag counts per station and month | [Data quality](docs/design-notes.md#gold-data-quality-per-station-and-month) |
| Gold: baselines | Persistence and linear regression per station, logged to MLflow on Databricks | [Baselines](docs/design-notes.md#gold-per-station-baselines) |
| Check against the thesis | A test rebuilds the thesis station's daily data and compares it with the thesis dataset, within documented tolerances | [Nuuksio check](docs/design-notes.md#nuuksio-check-against-the-thesis) |

## Results: per-station baselines

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/baselines-map-dark.png">
  <img alt="Map of Finland with 196 stations coloured by the linear model's RMSE: about 1.4 °C at sea and island stations in the south-west, rising to about 4 °C in northern Lapland" src="docs/images/baselines-map.png" width="520">
</picture>

A linear model on the thesis inputs beats persistence ("tomorrow's high equals today's") at all 196 stations scored, by a median of 6 %. The median RMSE is 2.63 °C, against 2.80 °C for persistence. The error rises from about 1.4 °C at the sea and island stations in the south-west to about 4 °C in northern Lapland. At Espoo Nuuksio, the thesis station, persistence gives 2.65 °C (2.64 in the thesis). The linear model gives 2.45 °C, against 2.31 °C in the thesis, whose inputs overlapped the target. The map is drawn by `scripts/plot_baselines_map.py`.

## Databricks job

The same code runs on Databricks Free Edition as a Lakeflow job with six tasks on serverless compute. It's deployed from the repo with a Databricks Asset Bundle (`databricks.yml`, `resources/`): the package is built as a wheel, and each task runs one of its console scripts. The tables are Unity Catalog managed Delta tables in `workspace.fmi_weather`, and the job is scheduled monthly. More in the [design notes](docs/design-notes.md#databricks-job).

```bash
databricks bundle deploy                 # builds the wheel and deploys the job
databricks bundle run fmi_pipeline       # incremental: only new or changed months
```

![The full-load run in the Databricks job UI: bronze 15m 45s, silver 20m 21s, then gold_daily, gold_dq and gold_features in 20–24 s each, all succeeded](docs/images/databricks-job-run.png)

| Run | Time |
|---|---|
| Full load, 2016–2025 (the screenshot; before the baselines task was added) | 36.9 min |
| Nothing new | 3.3 min (bronze checks 120 checksums, silver merges 0 of 120 months) |

How this was built, including the AI tools used: [docs/how-this-was-built.md](docs/how-this-was-built.md).

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
