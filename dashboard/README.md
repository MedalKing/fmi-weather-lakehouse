# Dashboard extract

`station_month_anomaly.csv`: the dbt model `station_month_anomaly` (dbt/models/marts) as CSV, the data for the Tableau Public dashboard ([build guide](../docs/tableau-dashboard.md)). It was written by [`scripts/export_dashboard_extract.py`](../scripts/export_dashboard_extract.py).

- **This version:** `--source local --check`, on 2026-12-07, from the local gold tables of the 2016–2025 full load (the same row counts as in Databricks: 698,842 station-days, 23,114 station-months). It covers 2016-01 to 2025-12: 23,114 rows, 211 stations. dbt's six singular tests passed on it. It was exported locally because the Databricks workspace refused compute that day.
- **Licence:** derived from Finnish Meteorological Institute open data, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence). The changes are the aggregation to station-months and the anomalies described in the build guide.
