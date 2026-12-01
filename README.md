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

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
