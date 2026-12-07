# Tableau Public dashboard: build guide

A one-page dashboard on [`dashboard/station_month_anomaly.csv`](../dashboard/station_month_anomaly.csv), the export of the dbt model `station_month_anomaly`. It answers two questions:

1. **How warm or cold was each month, and where?** The temperature anomaly per station and month, on a map and over time.
2. **How much of that rests on good data?** The share of quality-flagged hours, and the station-months left out of the anomalies.

Built in Tableau Public Desktop (Windows or macOS) and published to Tableau Public. Allow about 1–2 hours the first time.

**Or generate it.** [`scripts/make_tableau_workbook.py`](../scripts/make_tableau_workbook.py) writes this workbook, [`dashboard/fmi_weather_dashboard.twb`](../dashboard/fmi_weather_dashboard.twb), with everything in sections 1–4, and a `.hyper` extract of the CSV next to it. Tableau Public only opens and publishes extract-based workbooks; the extract is generated, not committed. The Hyper API needs CPython 3.9–3.13:

```bash
py -3.13 -m venv .venv-tableau
.venv-tableau\Scripts\python -m pip install tableauhyperapi
.venv-tableau\Scripts\python scripts/make_tableau_workbook.py   # --checks adds sheets for section 5
```

It differs from the manual steps in two details: the period filter is a `year` slider, and the title runs over two lines. Then open the workbook and go on with section 6.

## The data

One row per station and month, 2016-01 to 2026-11: 25,237 rows, 213 stations, 3.4 MB. The months from 2026 are compared with the 2016–2025 reference, so they're true out-of-reference anomalies.

| Field | Meaning |
|---|---|
| `fmisid`, `station_name`, `municipality` | Station. `station_name` is empty for the 36 stations outside FMI's station list. |
| `latitude`, `longitude`, `latitude_band` | Coordinates for the 177 stations in FMI's station list; the band is `unknown` for the others. |
| `month_start`, `year`, `month` | The month (`month_start` is its first day). |
| `tavg_mean_c` | The month's mean temperature, over the days whose mean rests on at least 20 of 24 hours. |
| `tavg_days`, `tavg_reliable` | Those days, and whether there are at least 20 of them. |
| `reference_tavg_c`, `reference_years` | The station's mean for this calendar month over 2016–2025, and how many reliable months it rests on. |
| `tavg_anomaly_c` | `tavg_mean_c − reference_tavg_c`. Empty unless the month is reliable and has at least 5 reference months. |
| `hours_expected`, `hours_present`, `hours_flagged` | Station-hours expected, received, and received with at least one quality flag. |
| `coverage_pct`, `flagged_pct` | The same as percentages for this one month. Use the hours to aggregate (below), not these. |
| `is_silent`, `in_reference_period` | No data at all that month; month within 2016–2025. |

**The anomaly is against a 10-year reference, not a 30-year climate normal.** It says how a month compares with the same station's 2016–2025 decade. By construction, a station's anomalies for one calendar month average to zero over 2016–2025 (a dbt test checks this), so the chart shows which years stood out within the decade, not a long-term warming trend. The months after 2025 aren't part of the reference. Say so on the dashboard.

## 1. Connect

1. **Connect → To a File → Text file**, and open `station_month_anomaly.csv`.
2. On the **Data Source** tab, check the types (click the icon above each column):
   - `fmisid`: **String** (an ID, not a number to sum).
   - `month_start`: **Date**.
   - `latitude`: **Geographic Role → Latitude**; `longitude`: **Geographic Role → Longitude**.
   - `tavg_reliable`, `is_silent`, `in_reference_period`: **Boolean**, if they came in as strings.
   - If `Enontekiö` shows as garbled text, set the file's **Character Set** to UTF-8 (right-click the table → Text File Properties).
3. **Add a data source filter** (top right of the Data Source tab): `latitude_band` excludes `unknown`. Then the map and the charts use the same 177 stations. Without it, the charts include 36 stations the map can't show.

Tableau shows field names in title case, for example `Tavg Anomaly C` for `tavg_anomaly_c`. The formulas below use the CSV names; pick the field from the list, and Tableau fills in its display name.

## 2. Calculated fields

Create each with **Analysis → Create Calculated Field**:

| Name | Formula | Format |
|---|---|---|
| `Anomaly °C` | `MEDIAN([tavg_anomaly_c])` | Number, 1 decimal, suffix ` °C` |
| `Flagged share` | `SUM([hours_flagged]) / SUM([hours_present])` | Percentage, 2 decimals |
| `Coverage` | `SUM([hours_present]) / SUM([hours_expected])` | Percentage, 1 decimal |
| `Months without anomaly` | `SUM(IIF(ISNULL([tavg_anomaly_c]), 1, 0))` | Number, 0 decimals |
| `Excluded share` | `[Months without anomaly] / COUNT([fmisid])` | Percentage, 1 decimal |
| `Anomaly, 12-month mean` | `WINDOW_AVG([Anomaly °C], -11, 0)` | Number, 1 decimal |
| `Station` | `IFNULL([station_name], "FMISID " + [fmisid])` | |

- **Why the median:** with one station selected, it's that station's anomaly. Across stations, one broken sensor can't pull it.
- **Why hours, not `AVG([flagged_pct])`:** a station-month with few hours would count as much as a full one. The hour-weighted share matches the pipeline's own figures: 0.96 % flagged over all stations and months (0.97 % over 2016–2025, as in silver).

## 3. Sheets

Use one diverging palette for every anomaly colour: **Color → Edit Colors → Orange-Blue Diverging**, tick **Reversed** if needed so that orange is warm and blue is cold, **Advanced → Center: 0**, and fix the range at **−6 to +6** so all sheets share it.

### Sheet "Map"
- **Marks:** Circle. Drag `longitude` to Columns and `latitude` to Rows, and set both to **Dimension** (or keep AVG and put `fmisid` on Detail).
- **Detail:** `fmisid`, `Station`. **Color:** `Anomaly °C`. **Size:** small, fixed.
- **Tooltip:** `Station`, `municipality`, `Anomaly °C`, `Flagged share`, `Months without anomaly`.
- **Map → Background Maps → Light**. Turn off map search and the toolbar (**Map → Map Options**) for a clean look.

### Sheet "Anomaly over time"
- **Columns:** `month_start` as continuous **Month** (the green pill, "MONTH(Month Start)" showing May 2015 style).
- **Rows:** `Anomaly °C`, then `Anomaly, 12-month mean`.
- First measure: **Bar**, colour `Anomaly °C`. Second: **Line**, dark grey, no colour.
- Right-click the second axis → **Dual Axis**, then **Synchronize Axis**, and hide the right axis header.
- Compute `Anomaly, 12-month mean` along `month_start` (**Edit Table Calculation → Specific Dimensions → Month of Month Start**).
- Title: "Monthly temperature anomaly, median over stations".

### Sheet "Data quality over time"
- **Columns:** `month_start` as continuous Month, as above.
- **Rows:** `Flagged share` (Line) and `Excluded share` (Bar), as two separate axes, not dual.
- Tooltip: `Flagged share`, `Coverage`, `Months without anomaly`, `CNT(fmisid)` (stations).
- Title: "Data quality: flagged hours and months left out of the anomalies".

### Optional sheet "Year × month"
- **Columns:** `month_start` as discrete **Month** (blue, Jan–Dec). **Rows:** `month_start` as discrete **Year**.
- **Marks:** Square, colour `Anomaly °C`, label `Anomaly °C`.
- Shows seasonality at a glance: which calendar months stood out in which year.

## 4. Dashboard

- **Size:** Fixed, 1200 × 800 (it fits Tableau Public's embed well).
- **Layout:**
  - **Title** across the top: "Finland's weather stations 2016–2026: monthly temperature anomalies and data quality".
  - **Left (about 40 %):** `Map`, with the colour legend under it.
  - **Right, top (about 60 % of the height):** `Anomaly over time`.
  - **Right, bottom:** `Data quality over time`.
  - **Footer:** a text box with the method and the source:
    > Anomaly: a month's mean temperature minus the same station's 2016–2025 mean for that calendar month (a 10-year reference, not a 30-year normal). Only months with at least 20 days of well-covered daily means; 494 of 21,736 station-months are left out. Flagged share: station-hours with at least one quality flag, out of those received. Data: Finnish Meteorological Institute open data, CC BY 4.0. Pipeline: github.com/MedalKing/fmi-weather-lakehouse
- **Filters**, shown at the top right, each set to **Apply to Worksheets → All Using This Data Source**:
  - `month_start` as **Range of Dates** (or `year` as a range slider): the map then shows the median anomaly for the chosen period.
  - `latitude_band`: multiple values, dropdown.
- **Action:** **Dashboard → Actions → Add Action → Filter**. Source sheet `Map`, targets `Anomaly over time` and `Data quality over time`, run on **Select**, and on clearing the selection **Show all values**. Clicking a station then shows its own anomalies and flags.

## 5. Check the numbers

With the data source filter on and nothing selected, Tableau should show:

- Station-months: 21,736, from 177 stations. 167 of them have anomalies, and 494 station-months (2.3 %) have none.
- Flagged share over everything: 0.97 %. Coverage: 99.1 %.
- The warmest month: January 2020, median anomaly +5.4 °C over 163 stations. The coldest: February 2026, −6.7 °C (164 stations), then January 2016, −5.8 °C.
- The warmest year by median anomaly: 2020 (+1.4 °C), then 2025 (+1.2 °C). 2026 so far (January–November): +0.5 °C.
- The highest flagged share by station: Muonio Laukukero (8.42 %), then Enontekiö Kilpisjärvi Saana (8.08 %). By month: January 2021 (4.73 %).

If one of these is off, check the data source filter, the field types and that `Anomaly °C` uses MEDIAN.

These are from the extract exported on 2026-12-07 (data to November 2026). After the next monthly update, a re-export adds a month, and the figures change slightly.

## 6. Publish

1. **File → Save to Tableau Public As…**, sign in, and name it "FMI weather anomalies and data quality".
2. On the workbook's Tableau Public page: add a description (at most 230 characters, so a short form of the footer) and the GitHub repo as the external link, and under **Settings** consider turning off "Show workbook sheets as tabs".
3. Take a screenshot of the dashboard at 1200 × 800 and save it as `docs/images/tableau-dashboard.png`.
4. Put the link in the README's [Dashboard](../README.md#dashboard) section.

## Re-exporting

```bash
# From Databricks, once dbt build has run there (reads workspace.fmi_weather_dbt.station_month_anomaly; --schema for another):
python scripts/export_dashboard_extract.py --source databricks
# From the local gold tables, with dbt's singular tests run on them:
python scripts/export_dashboard_extract.py --source local --delta-dir data/delta --check
```

Then **Data → Refresh** in Tableau, or **Data → Replace Data Source** if the file moved.
