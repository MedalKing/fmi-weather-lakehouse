# Test fixtures

Source: Finnish Meteorological Institute, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) (FMI's [open data licence](https://en.ilmatieteenlaitos.fi/open-data-licence)).

| File | Origin | Changes |
|---|---|---|
| `stations_network121_sample.xml` | `fmi::ef::stations` with `networkid=121`, downloaded 2026-12-01 | Kept 3 of the 182 stations (fmisid 100908, 100971 and 102008, which has no WMO code); `numberMatched`/`numberReturned` set to 3 |
| `observations_hourly_sample.xml` | `fmi::observations::weather::hourly::multipointcoverage`, `bbox=24.8,60.1,25.0,60.2`, 2025-06-01 00:00–02:00 UTC, the 12 pinned parameters, downloaded 2026-12-01 | None: a complete small response (stations 100971 and 100996, 3 hours each, with `NaN` precipitation at Harmaja) |
| `nuuksio_hourly.csv.gz` | Espoo Nuuksio's (fmisid 852678) hourly silver rows, 2016–2025, built from `fmi::observations::weather::hourly::multipointcoverage` downloads of 2026-12-01 by `scripts/make_nuuksio_fixture.py` | Only the columns gold daily uses (timestamp, hourly maximum, minimum and mean temperature, precipitation and the QC flags), as CSV, gzipped |
| `nuuksio_daily_clean.csv.gz` | The thesis's `data/processed/nuuksio_daily_clean.csv` ([MedalKing/interpretability-regularization-weather](https://github.com/MedalKing/interpretability-regularization-weather)), itself from FMI's daily download service, accessed 2026-02-05 | Gzipped. The thesis's own changes to FMI's file are described in its `data/README.md`: renamed columns, precipitation codes -1 and 0 set to 0.0, and added day-of-year columns |
