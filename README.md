# fmi-weather-lakehouse

PySpark and Delta Lake pipeline over Finnish Meteorological Institute open weather data, run on Databricks.

Work in progress. The full README with an architecture diagram and the real numbers comes at the end of the core milestone.

## Local development

Requirements: Python 3.11+ and Java 17. Alternatively, open the repo in the dev container (`.devcontainer/`), which has both.

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check . && ruff format --check .
pytest
```

The first Spark start downloads the Delta Lake JARs from Maven Central.

Pinned versions: PySpark 4.2.0 with delta-spark 4.4.1 (delta-spark 4.4.x allows PySpark up to 4.2.0).

## Licence

Code: [MIT](LICENSE).

Data: Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). Any FMI-derived files in this repository (for example test fixtures) are under CC BY 4.0, and the changes made to them are described next to the files.
