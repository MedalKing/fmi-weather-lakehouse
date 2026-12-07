# Dashboard extract

`station_month_anomaly.csv`: the dbt model `station_month_anomaly` (dbt/models/marts) as CSV, the data for the Tableau Public dashboard ([build guide](../docs/tableau-dashboard.md)). It was written by [`scripts/export_dashboard_extract.py`](../scripts/export_dashboard_extract.py).

- **This version:** `--source databricks`, on 2026-12-07, after `dbt build` (98 of 98 models and tests passed) into a dev schema. It covers 2016-01 to 2026-11: 25,237 rows, 213 stations.
- **Cross-check:** a `--source local --check` export from the local gold tables of the 2016–2025 full load gave the same 23,114 station-months for 2016–2025, with the same anomalies to within 0.01 °C (rounding), and the same hours and stations.
- **Licence:** derived from Finnish Meteorological Institute open data, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). The changes are the aggregation to station-months and the anomalies described in the build guide.
