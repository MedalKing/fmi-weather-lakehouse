# Test fixtures

Source: Finnish Meteorological Institute, [CC BY 4.0](https://en.ilmatieteenlaitos.fi/open-data-licence).

| File | Origin | Changes |
|---|---|---|
| `stations_network121_sample.xml` | `fmi::ef::stations` with `networkid=121`, downloaded 2026-12-01 | Kept 3 of the 182 stations (fmisid 100908, 100971 and 102008, which has no WMO code); `numberMatched`/`numberReturned` set to 3 |
| `observations_hourly_sample.xml` | `fmi::observations::weather::hourly::multipointcoverage`, `bbox=24.8,60.1,25.0,60.2`, 2025-06-01 00:00–02:00 UTC, the 12 pinned parameters, downloaded 2026-12-01 | None: a complete small response (stations 100971 and 100996, 3 hours each, with `NaN` precipitation at Harmaja) |
