# ruff: noqa: E501  (the workbook XML is written as long literal lines)
"""Write the Tableau workbook for the dashboard described in docs/tableau-dashboard.md.

Writes two files next to the extract CSV:

- dashboard/fmi_weather_dashboard.twb: the workbook (data source with field types, the
  latitude_band <> 'unknown' data source filter, the calculated fields, the sheets Map,
  Anomaly over time and Data quality over time, and the 1200 x 800 dashboard with its
  filters and the Map filter action). It refers to the CSV and the extract by relative
  paths, so it opens from the dashboard folder of any checkout.
- dashboard/station_month_anomaly.hyper: a Tableau extract of the CSV. Tableau Public
  only opens and publishes workbooks whose data source is an extract; this file is
  generated, not committed (see .gitignore).

Run (Tableau's Hyper API has wheels for CPython 3.9-3.13, not for the project's 3.14+):

    py -3.13 -m venv .venv-tableau
    .venv-tableau\\Scripts\\python -m pip install tableauhyperapi
    .venv-tableau\\Scripts\\python scripts/make_tableau_workbook.py

Then open dashboard/fmi_weather_dashboard.twb in Tableau Public Desktop.
Options: --checks adds text-table sheets with the numbers from section 5 of the guide
(--out check.twb --first-sheet "Check totals" writes such a copy that opens on one of them);
--reuse-extract keeps the existing .hyper; --no-extract writes a live CSV connection only
(Tableau Desktop opens that, Tableau Public does not).
"""

import argparse
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

_ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
_ap.add_argument(
    "--dashboard-dir", type=Path, default=Path(__file__).resolve().parent.parent / "dashboard"
)
_ap.add_argument(
    "--checks", action="store_true", help="add sheets for the guide's section 5 checks"
)
_ap.add_argument("--no-extract", action="store_true", help="skip the .hyper extract")
_ap.add_argument(
    "--reuse-extract",
    action="store_true",
    help="refer to the existing .hyper without rebuilding it",
)
_ap.add_argument(
    "--out", help="workbook file name in the dashboard folder (default fmi_weather_dashboard.twb)"
)
_ap.add_argument("--first-sheet", help="list this sheet first, so Tableau opens on it")
_args = _ap.parse_args()
OUT = _args.dashboard_dir / (_args.out or "fmi_weather_dashboard.twb")
CSV = _args.dashboard_dir / "station_month_anomaly.csv"
HYPER = _args.dashboard_dir / "station_month_anomaly.hyper"
CSV_DIR = "."  # textscan directory, relative to the workbook
WITH_CHECKS = _args.checks
WITH_EXTRACT = not _args.no_extract

DS = "federated.0fmiweather0anomaly0000000"
CONN = "textscan.0fmiweather0anomaly0000000"
D = f"[{DS}]"

COLS = [  # name, datatype, role, type, extra attrs
    ("fmisid", "string", "dimension", "nominal", ""),
    ("station_name", "string", "dimension", "nominal", ""),
    ("municipality", "string", "dimension", "nominal", ""),
    ("latitude", "real", "dimension", "quantitative", " semantic-role='[Geographical].[Latitude]'"),
    (
        "longitude",
        "real",
        "dimension",
        "quantitative",
        " semantic-role='[Geographical].[Longitude]'",
    ),
    ("latitude_band", "string", "dimension", "nominal", ""),
    ("month_start", "date", "dimension", "ordinal", ""),
    ("year", "integer", "dimension", "ordinal", ""),
    ("month", "integer", "dimension", "ordinal", ""),
    ("in_reference_period", "boolean", "dimension", "nominal", ""),
    ("days_in_month", "integer", "measure", "quantitative", ""),
    ("tavg_days", "integer", "measure", "quantitative", ""),
    ("tavg_reliable", "boolean", "dimension", "nominal", ""),
    ("tavg_mean_c", "real", "measure", "quantitative", ""),
    ("reference_tavg_c", "real", "measure", "quantitative", ""),
    ("reference_years", "integer", "measure", "quantitative", ""),
    ("tavg_anomaly_c", "real", "measure", "quantitative", ""),
    ("hours_expected", "integer", "measure", "quantitative", ""),
    ("hours_present", "integer", "measure", "quantitative", ""),
    ("hours_flagged", "integer", "measure", "quantitative", ""),
    ("coverage_pct", "real", "measure", "quantitative", ""),
    ("flagged_pct", "real", "measure", "quantitative", ""),
    ("is_silent", "boolean", "dimension", "nominal", ""),
]

# id, caption, datatype, role, type, formula, default-format
CALCS = [
    (
        "Calculation_0000000000000001",
        "Anomaly °C",
        "real",
        "measure",
        "quantitative",
        "MEDIAN([tavg_anomaly_c])",
        'n+#,##0.0" °C";-#,##0.0" °C"',
    ),
    (
        "Calculation_0000000000000002",
        "Flagged share",
        "real",
        "measure",
        "quantitative",
        "SUM([hours_flagged]) / SUM([hours_present])",
        "p0.00%",
    ),
    (
        "Calculation_0000000000000003",
        "Coverage",
        "real",
        "measure",
        "quantitative",
        "SUM([hours_present]) / SUM([hours_expected])",
        "p0.0%",
    ),
    (
        "Calculation_0000000000000004",
        "Months without anomaly",
        "integer",
        "measure",
        "quantitative",
        "SUM(IIF(ISNULL([tavg_anomaly_c]), 1, 0))",
        "n#,##0",
    ),
    (
        "Calculation_0000000000000005",
        "Excluded share",
        "real",
        "measure",
        "quantitative",
        "[Calculation_0000000000000004] / COUNT([fmisid])",
        "p0.0%",
    ),
    (
        "Calculation_0000000000000006",
        "Anomaly, 12-month mean",
        "real",
        "measure",
        "quantitative",
        "WINDOW_AVG([Calculation_0000000000000001], -11, 0)",
        'n+#,##0.0" °C";-#,##0.0" °C"',
    ),
    (
        "Calculation_0000000000000007",
        "Station",
        "string",
        "dimension",
        "nominal",
        'IFNULL([station_name], "FMISID " + [fmisid])',
        None,
    ),
]
CHECK_CALCS = [
    (
        "Calculation_0000000000000901",
        "Check: totals",
        "string",
        "measure",
        "nominal",
        '"Station-months " + STR(COUNT([fmisid])) + " | stations " + STR(COUNTD([fmisid]))'
        ' + " | with anomalies " + STR(COUNTD(IF NOT ISNULL([tavg_anomaly_c]) THEN [fmisid] END))'
        ' + " | months without anomaly " + STR([Calculation_0000000000000004])'
        ' + " | excluded " + STR(ROUND([Calculation_0000000000000005] * 100, 2)) + " %"'
        ' + " | flagged " + STR(ROUND([Calculation_0000000000000002] * 100, 3)) + " %"'
        ' + " | coverage " + STR(ROUND([Calculation_0000000000000003] * 100, 2)) + " %"',
        None,
    ),
    (
        "Calculation_0000000000000902",
        "Check: stations with anomaly",
        "integer",
        "measure",
        "quantitative",
        "COUNTD(IF NOT ISNULL([tavg_anomaly_c]) THEN [fmisid] END)",
        "n#,##0",
    ),
    (
        "Calculation_0000000000000903",
        "Check: extreme month",
        "boolean",
        "measure",
        "nominal",
        "ABS([Calculation_0000000000000001]) >= 5.4",
        None,
    ),
    (
        "Calculation_0000000000000904",
        "Check: high flagged station",
        "boolean",
        "measure",
        "nominal",
        "[Calculation_0000000000000002] >= 0.08",
        None,
    ),
    (
        "Calculation_0000000000000905",
        "Check: high flagged month",
        "boolean",
        "measure",
        "nominal",
        "[Calculation_0000000000000002] >= 0.045",
        None,
    ),
]
ALL_CALCS = CALCS + (CHECK_CALCS if WITH_CHECKS else [])
C = {c[1]: c[0] for c in ALL_CALCS}

FOOTER = (
    "Anomaly: a month's mean temperature minus the same station's 2016–2025 mean for that calendar month "
    "(a 10-year reference, not a 30-year normal). Only months with at least 20 days of well-covered daily "
    "means; 494 of 21,736 station-months are left out. Flagged share: station-hours with at least one "
    "quality flag, out of those received. Data: Finnish Meteorological Institute open data, CC BY 4.0. "
    "Pipeline: github.com/MedalKing/fmi-weather-lakehouse"
)
TITLE_1 = "Finland's weather stations 2016–2026"
TITLE_2 = "Monthly temperature anomalies and data quality"


def a(s):
    return quoteattr(s)


CAPTIONS = {
    "fmisid": "FMISID",
    "station_name": "Station name",
    "municipality": "Municipality",
    "latitude": "Latitude",
    "longitude": "Longitude",
    "latitude_band": "Latitude band",
    "month_start": "Month",
    "year": "Year",
    "month": "Calendar month",
}


def col_xml(indent="      "):
    out = []
    for n, dt, role, typ, extra in COLS:
        cap = f" caption={a(CAPTIONS[n])}" if n in CAPTIONS else ""
        out.append(
            f"{indent}<column{cap} datatype='{dt}' name='[{n}]' role='{role}' type='{typ}'{extra} />"
        )
    for cid, cap, dt, role, typ, f, fmt in ALL_CALCS:
        fa = f" default-format={a(fmt)}" if fmt else ""
        out.append(
            f"{indent}<column caption={a(cap)} datatype='{dt}'{fa} name='[{cid}]' role='{role}' type='{typ}'>"
        )
        out.append(f"{indent}  <calculation class='tableau' formula={a(f)} />")
        out.append(f"{indent}</column>")
    return "\n".join(out)


def ci(col, deriv, name, typ, inner=""):
    if inner:
        return (
            f"            <column-instance column='[{col}]' derivation='{deriv}' name='[{name}]' pivot='key' type='{typ}'>\n"
            f"              {inner}\n            </column-instance>"
        )
    return f"            <column-instance column='[{col}]' derivation='{deriv}' name='[{name}]' pivot='key' type='{typ}' />"


def usr(label, inner=""):
    cid = C[label]
    return ci(cid, "User", f"usr:{cid}:qk", "quantitative", inner)


def F(name):
    return f"{D}.[{name}]"


def U(label, suffix="qk"):
    return F(f"usr:{C[label]}:{suffix}")


def deps(instances):
    return (
        f"        <datasource-dependencies datasource='{DS}'>\n"
        + col_xml("          ")
        + "\n"
        + "\n".join(instances)
        + "\n        </datasource-dependencies>"
    )


def title_xml(text):
    return (
        f"  <layout-options>\n    <title>\n      <formatted-text>\n"
        f"        <run bold='true' fontsize='11'>{escape(text)}</run>\n"
        f"      </formatted-text>\n    </title>\n  </layout-options>\n"
    )


def worksheet(
    name, title, instances, panes, rows, cols, extra_view="", style="", uid="0", mapsrc=False
):
    return f"""    <worksheet name={a(name)}>
{title_xml(title) if title else ""}      <table>
        <view>
          <datasources>
            <datasource caption='station_month_anomaly' name='{DS}' />
          </datasources>
{"          <mapsources>" + chr(10) + "            <mapsource name='Tableau' />" + chr(10) + "          </mapsources>" + chr(10) if mapsrc else ""}{deps(instances)}
{extra_view}          <aggregation value='true' />
        </view>
        <style>
{style}        </style>
        <panes>
{panes}
        </panes>
        <rows>{rows}</rows>
        <cols>{cols}</cols>
      </table>
    </worksheet>"""


def pane(mark, enc="", pid=None, yaxis=None, style=""):
    attrs = ""
    if pid is not None:
        attrs += f" id='{pid}'"
    attrs += " selection-relaxation-option='selection-relaxation-allow'"
    if yaxis:
        attrs += f" y-axis-name='{yaxis}'"
    return f"""          <pane{attrs}>
            <view>
              <breakdown value='auto' />
            </view>
            <mark class='{mark}' />
            <encodings>
{enc}            </encodings>
{style}          </pane>"""


MONTH_QK = F("tmn:month_start:qk")
inst_month = ci("month_start", "Month-Trunc", "tmn:month_start:qk", "quantitative")
inst_fmisid = ci("fmisid", "None", "none:fmisid:nk", "nominal")
inst_cnt = ci("fmisid", "Count", "cnt:fmisid:qk", "quantitative")

# ---- Map
map_inst = [
    ci("latitude", "None", "none:latitude:qk", "quantitative"),
    ci("longitude", "None", "none:longitude:qk", "quantitative"),
    inst_fmisid,
    ci(C["Station"], "None", f"none:{C['Station']}:nk", "nominal"),
    ci("municipality", "Attribute", "attr:municipality:nk", "nominal"),
    usr("Anomaly °C"),
    usr("Flagged share"),
    usr("Months without anomaly"),
]
map_enc = (
    f"              <color column='{U('Anomaly °C')}' />\n"
    f"              <lod column='{F('none:fmisid:nk')}' />\n"
    f"              <lod column='{F('none:' + C['Station'] + ':nk')}' />\n"
    f"              <tooltip column='{F('attr:municipality:nk')}' />\n"
    f"              <tooltip column='{U('Flagged share')}' />\n"
    f"              <tooltip column='{U('Months without anomaly')}' />\n"
)
map_pane_style = """            <customized-tooltip>
              <formatted-text>
                <run bold='true'>&lt;[{ds}].[none:{st}:nk]&gt;</run>
                <run>, &lt;[{ds}].[attr:municipality:nk]&gt;&#10;Median anomaly: </run>
                <run bold='true'>&lt;[{ds}].[usr:{an}:qk]&gt;</run>
                <run>&#10;Flagged hours: &lt;[{ds}].[usr:{fl}:qk]&gt;&#10;Months without anomaly: &lt;[{ds}].[usr:{mw}:qk]&gt;</run>
              </formatted-text>
            </customized-tooltip>
            <style>
              <style-rule element='mark'>
                <format attr='size' value='0.6' />
                <format attr='mark-color' value='#ffffff' />
                <format attr='stroke-color' value='#5c5c5c' />
                <format attr='has-stroke' value='true' />
              </style-rule>
            </style>
""".format(
    ds=DS,
    st=C["Station"],
    an=C["Anomaly °C"],
    fl=C["Flagged share"],
    mw=C["Months without anomaly"],
)
ws_map = worksheet(
    "Map",
    "Median anomaly by station",
    map_inst,
    pane("Circle", map_enc, style=map_pane_style),
    F("none:latitude:qk"),
    F("none:longitude:qk"),
    style=f"""          <style-rule element='mark'>
            <encoding attr='color' field='{U("Anomaly °C")}' max='6.0' min='-6.0' palette='orange_blue_diverging_10_0' reverse='true' type='interpolated' />
          </style-rule>
""",
    uid="1",
    mapsrc=True,
)

# ---- Anomaly over time (dual axis bar + 12-month line)
an_inst = [
    inst_month,
    usr("Anomaly °C"),
    usr(
        "Anomaly, 12-month mean",
        f"<table-calc ordering-field='{MONTH_QK}' ordering-type='Field' />",
    ),
]
an_panes = "\n".join(
    [
        pane("Automatic"),
        pane(
            "Bar",
            f"              <color column='{U('Anomaly °C')}' />\n",
            pid=1,
            yaxis=U("Anomaly °C"),
        ),
        pane(
            "Line",
            "",
            pid=2,
            yaxis=U("Anomaly, 12-month mean"),
            style="""            <style>
              <style-rule element='mark'>
                <format attr='mark-color' value='#333333' />
                <format attr='size' value='1.5' />
              </style-rule>
            </style>
""",
        ),
    ]
)
an_style = f"""          <style-rule element='mark'>
            <encoding attr='color' field='{U("Anomaly °C")}' max='6.0' min='-6.0' palette='orange_blue_diverging_10_0' reverse='true' type='interpolated' />
          </style-rule>
          <style-rule element='axis'>
            <encoding attr='space' class='0' field='{U("Anomaly, 12-month mean")}' field-type='quantitative' fold='true' scope='rows' synchronized='true' type='space' />
            <format attr='display' class='0' field='{U("Anomaly, 12-month mean")}' value='false' />
            <format attr='title' class='0' field='{U("Anomaly °C")}' value='Anomaly (°C)' />
            <format attr='title' class='0' field='{MONTH_QK}' value='' />
          </style-rule>
"""
ws_an = worksheet(
    "Anomaly over time",
    "Monthly temperature anomaly, median over stations",
    an_inst,
    an_panes,
    f"({U('Anomaly °C')} + {U('Anomaly, 12-month mean')})",
    MONTH_QK,
    style=an_style,
    uid="2",
)

# ---- Data quality over time
dq_inst = [
    inst_month,
    usr("Flagged share"),
    usr("Excluded share"),
    usr("Coverage"),
    usr("Months without anomaly"),
    inst_cnt,
]
dq_tt = (
    f"              <tooltip column='{U('Coverage')}' />\n"
    f"              <tooltip column='{U('Months without anomaly')}' />\n"
    f"              <tooltip column='{F('cnt:fmisid:qk')}' />\n"
)
dq_panes = "\n".join(
    [
        pane("Automatic", dq_tt),
        pane(
            "Line",
            dq_tt,
            pid=1,
            yaxis=U("Flagged share"),
            style="""            <style>
              <style-rule element='mark'>
                <format attr='mark-color' value='#4e79a7' />
              </style-rule>
            </style>
""",
        ),
        pane(
            "Bar",
            dq_tt,
            pid=2,
            yaxis=U("Excluded share"),
            style="""            <style>
              <style-rule element='mark'>
                <format attr='mark-color' value='#9c9c9c' />
              </style-rule>
            </style>
""",
        ),
    ]
)
dq_style = f"""          <style-rule element='axis'>
            <format attr='title' class='0' field='{U("Flagged share")}' value='Flagged' />
            <format attr='title' class='0' field='{U("Excluded share")}' value='Left out' />
            <format attr='title' class='0' field='{MONTH_QK}' value='' />
          </style-rule>
"""
ws_dq = worksheet(
    "Data quality over time",
    "Data quality: flagged hours and months left out of the anomalies",
    dq_inst,
    dq_panes,
    f"({U('Flagged share')} / {U('Excluded share')})",
    MONTH_QK,
    style=dq_style,
    uid="3",
)

worksheets = [ws_map, ws_an, ws_dq]

if WITH_CHECKS:

    def bool_filter(label):
        return (
            f"          <filter class='categorical' column='{U(label, 'nk')}'>\n"
            f"            <groupfilter function='member' level='[usr:{C[label]}:nk]' member='true' user:ui-domain='database' user:ui-enumeration='inclusive' user:ui-marker='enumerate' />\n"
            f"          </filter>\n"
        )

    def binst(label):
        cid = C[label]
        return ci(cid, "User", f"usr:{cid}:nk", "nominal")

    tot_measures = [
        F("cnt:fmisid:qk"),
        F("ctd:fmisid:qk"),
        U("Check: stations with anomaly"),
        U("Months without anomaly"),
        U("Excluded share"),
        U("Flagged share"),
        U("Coverage"),
    ]
    tot_inst = [
        inst_cnt,
        ci("fmisid", "CountD", "ctd:fmisid:qk", "quantitative"),
        usr("Check: stations with anomaly"),
        usr("Months without anomaly"),
        usr("Excluded share"),
        usr("Flagged share"),
        usr("Coverage"),
    ]
    members = "\n".join(
        f"            <groupfilter function='member' level='[:Measure Names]' member={a(chr(34) + m + chr(34))} />"
        for m in tot_measures
    )
    tot_filter = (
        f"          <filter class='categorical' column='{D}.[:Measure Names]'>\n"
        f"            <groupfilter function='union' user:op='manual'>\n{members}\n"
        f"            </groupfilter>\n          </filter>\n"
    )
    worksheets.append(
        worksheet(
            "Check totals",
            "",
            tot_inst,
            pane("Text", f"              <text column='{D}.[Multiple Values]' />\n"),
            f"{D}.[:Measure Names]",
            "",
            extra_view=tot_filter,
            uid="4",
        )
    )
    # warmest / coldest months
    m_inst = [
        ci("month_start", "Month-Trunc", "tmn:month_start:ok", "ordinal"),
        usr("Anomaly °C"),
        usr("Check: stations with anomaly"),
        binst("Check: extreme month"),
    ]
    worksheets.append(
        worksheet(
            "Check months",
            "",
            m_inst,
            pane(
                "Text",
                f"              <text column='{U('Anomaly °C')}' />\n              <text column='{U('Check: stations with anomaly')}' />\n",
            ),
            F("tmn:month_start:ok"),
            "",
            extra_view=bool_filter("Check: extreme month"),
            uid="5",
        )
    )
    # years
    y_inst = [ci("month_start", "Year", "yr:month_start:ok", "ordinal"), usr("Anomaly °C")]
    worksheets.append(
        worksheet(
            "Check years",
            "",
            y_inst,
            pane("Text", f"              <text column='{U('Anomaly °C')}' />\n"),
            F("yr:month_start:ok"),
            "",
            uid="6",
        )
    )
    # stations by flagged share
    s_inst = [
        ci(C["Station"], "None", f"none:{C['Station']}:nk", "nominal"),
        usr("Flagged share"),
        binst("Check: high flagged station"),
    ]
    worksheets.append(
        worksheet(
            "Check stations",
            "",
            s_inst,
            pane("Text", f"              <text column='{U('Flagged share')}' />\n"),
            F("none:" + C["Station"] + ":nk"),
            "",
            extra_view=bool_filter("Check: high flagged station"),
            uid="7",
        )
    )
    f_inst = [
        ci("month_start", "Month-Trunc", "tmn:month_start:ok", "ordinal"),
        usr("Flagged share"),
        binst("Check: high flagged month"),
    ]
    worksheets.append(
        worksheet(
            "Check flagged months",
            "",
            f_inst,
            pane("Text", f"              <text column='{U('Flagged share')}' />\n"),
            F("tmn:month_start:ok"),
            "",
            extra_view=bool_filter("Check: high flagged month"),
            uid="8",
        )
    )

# ---- Dashboard (fixed 1200 x 800, floating zones in 100000 units)
W, H = 1200, 800


def z(px, py, pw, ph):
    return f"x='{round(px * 100000 / W)}' y='{round(py * 100000 / H)}' w='{round(pw * 100000 / W)}' h='{round(ph * 100000 / H)}'"


DASH = "FMI weather dashboard"
zones = [
    f"""        <zone id='3' type-v2='text' {z(12, 2, 640, 34)}>
          <formatted-text>
            <run bold='true' fontcolor='#1f1f1f' fontsize='16'>{escape(TITLE_1)}</run>
          </formatted-text>
          <zone-style>
            <format attr='border-style' value='none' />
            <format attr='margin' value='2' />
          </zone-style>
        </zone>""",
    f"""        <zone id='11' type-v2='text' {z(12, 36, 640, 28)}>
          <formatted-text>
            <run fontcolor='#555555' fontsize='12'>{escape(TITLE_2)}</run>
          </formatted-text>
          <zone-style>
            <format attr='border-style' value='none' />
            <format attr='margin' value='2' />
          </zone-style>
        </zone>""",
    f"""        <zone id='4' mode='slider' name='Anomaly over time' param='{F("none:year:qk")}' type-v2='filter' {z(660, 4, 262, 60)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='5' mode='checkdropdown' name='Map' param='{F("none:latitude_band:nk")}' type-v2='filter' values='database' {z(930, 4, 262, 60)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='6' name='Map' {z(8, 66, 452, 590)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='7' name='Map' param='{U("Anomaly °C")}' type-v2='color' {z(8, 656, 452, 58)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='8' name='Anomaly over time' {z(468, 66, 724, 380)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='9' name='Data quality over time' {z(468, 448, 724, 266)}>
          <zone-style>
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
    f"""        <zone id='10' type-v2='text' {z(12, 716, 1176, 82)}>
          <formatted-text>
            <run fontcolor='#555555' fontsize='8'>{escape(FOOTER)}</run>
          </formatted-text>
          <zone-style>
            <format attr='border-color' value='#e0e0e0' />
            <format attr='border-style' value='solid' />
            <format attr='border-width' value='0' />
            <format attr='margin' value='4' />
          </zone-style>
        </zone>""",
]
dashboard = f"""    <dashboard name={a(DASH)}>
      <style />
      <size maxheight='{H}' maxwidth='{W}' minheight='{H}' minwidth='{W}' sizing-mode='fixed' />
      <zones>
        <zone h='100000' id='1' type-v2='layout-basic' w='100000' x='0' y='0'>
{chr(10).join(zones)}
        </zone>
      </zones>
    </dashboard>"""

actions = f"""  <actions>
    <action caption='Filter the charts by the selected stations' name='[Action1_0000000000000001]'>
      <activation auto-clear='true' type='on-select' />
      <source dashboard={a(DASH)} type='sheet' worksheet='Map' />
      <command command='tsc:tsl-filter'>
        <param name='exclude' value='Map' />
        <param name='special-fields' value='all' />
        <param name='target' value={a(DASH)} />
      </command>
    </action>
  </actions>"""

shared = f"""  <shared-views>
    <shared-view name='{DS}'>
      <datasources>
        <datasource caption='station_month_anomaly' name='{DS}' />
      </datasources>
      <datasource-dependencies datasource='{DS}'>
          <column caption='Year' datatype='integer' name='[year]' role='dimension' type='ordinal' />
          <column datatype='string' name='[latitude_band]' role='dimension' type='nominal' />
{ci("year", "None", "none:year:qk", "quantitative")}
{ci("latitude_band", "None", "none:latitude_band:nk", "nominal")}
      </datasource-dependencies>
      <filter class='quantitative' column='{F("none:year:qk")}' included-values='in-range' />
      <filter class='categorical' column='{F("none:latitude_band:nk")}'>
        <groupfilter function='level-members' level='[none:latitude_band:nk]' user:ui-enumeration='all' user:ui-marker='enumerate' />
      </filter>
    </shared-view>
  </shared-views>"""

rel_cols = "\n".join(
    f"              <column datatype='{dt}' name='{n}' ordinal='{i}' />"
    for i, (n, dt, *_r) in enumerate(COLS)
)

anom_inst = f"usr:{C['Anomaly °C']}:qk"
extract_xml = (
    f"""      <extract count='-1' enabled='true' units='records'>
        <connection access_mode='readonly' authentication='auth-none' author-locale='en_US' class='hyper' dbname={a(HYPER.name)} default-settings='hyper' schema='Extract' sslmode='' tablename='Extract' username='tableau-internal-user'>
          <relation name='Extract' table='[Extract].[Extract]' type='table' />
          <refresh increment-key='' incremental-updates='false' />
        </connection>
      </extract>
"""
    if WITH_EXTRACT
    else ""
)
windows_xml = (
    ""
    if _args.first_sheet
    else f"""  <windows source-height='30'>
    <window class='dashboard' maximized='true' name={a(DASH)}>
      <viewpoints>
        <viewpoint name='Anomaly over time'>
          <zoom type='entire-view' />
        </viewpoint>
        <viewpoint name='Data quality over time'>
          <zoom type='entire-view' />
        </viewpoint>
        <viewpoint name='Map'>
          <zoom type='entire-view' />
        </viewpoint>
      </viewpoints>
      <active id='-1' />
      <device-preview />
    </window>
  </windows>
"""
)
workbook = f"""<?xml version='1.0' encoding='utf-8' ?>
<workbook original-version='18.1' source-build='2026.3.2 (20263.26.1120.1648)' source-platform='win' version='18.1' locale='en_US' xmlns:user='http://www.tableausoftware.com/xml/user'>
  <preferences>
    <preference name='ui.encoding.shelf.height' value='24' />
    <preference name='ui.shelf.height' value='26' />
  </preferences>
  <datasources>
    <datasource caption='station_month_anomaly' inline='true' name='{DS}' version='18.1'>
      <connection class='federated'>
        <named-connections>
          <named-connection caption='station_month_anomaly' name='{CONN}'>
            <connection class='textscan' directory={a(CSV_DIR)} filename='station_month_anomaly.csv' password='' server='' />
          </named-connection>
        </named-connections>
        <relation connection='{CONN}' name='station_month_anomaly.csv' table='[station_month_anomaly#csv]' type='table'>
          <columns character-set='UTF-8' header='yes' locale='en_US' separator=','>
{rel_cols}
          </columns>
        </relation>
      </connection>
      <aliases enabled='yes' />
{col_xml()}
{extract_xml}      <layout dim-ordering='alphabetic' dim-percentage='0.5' measure-ordering='alphabetic' measure-percentage='0.4' show-structure='true' />
      <semantic-values>
        <semantic-value key='[Country].[Name]' value='&quot;Finland&quot;' />
      </semantic-values>
      <filter class='categorical' column='[latitude_band]' filter-group='2'>
        <groupfilter function='except' user:ui-domain='database' user:ui-enumeration='exclusive' user:ui-marker='enumerate'>
          <groupfilter function='level-members' level='[latitude_band]' />
          <groupfilter function='member' level='[latitude_band]' member='&quot;unknown&quot;' />
        </groupfilter>
      </filter>
    </datasource>
  </datasources>
  <mapsources>
    <mapsource name='Tableau' />
  </mapsources>
{shared}
{actions}
  <worksheets>
{chr(10).join(sorted(worksheets, key=lambda w: f"<worksheet name={a(_args.first_sheet)}>" not in w) if _args.first_sheet else worksheets)}
  </worksheets>
  <dashboards>
{dashboard}
  </dashboards>
{windows_xml}</workbook>
"""
HYPER_TYPES = {
    "string": "TEXT",
    "real": "DOUBLE PRECISION",
    "integer": "BIGINT",
    "date": "DATE",
    "boolean": "BOOL",
}


def write_extract():
    from tableauhyperapi import (
        Connection,
        CreateMode,
        HyperProcess,
        Telemetry,
        escape_string_literal,
    )

    cols = ", ".join(f'"{n}" {HYPER_TYPES[dt]}' for n, dt, *_r in COLS)
    with (
        HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper,
        Connection(hyper.endpoint, str(HYPER), CreateMode.CREATE_AND_REPLACE) as conn,
    ):
        conn.execute_command('CREATE SCHEMA "Extract"')
        conn.execute_command(f'CREATE TABLE "Extract"."Extract" ({cols})')
        n = conn.execute_command(
            f'COPY "Extract"."Extract" FROM {escape_string_literal(str(CSV))} '
            "WITH (FORMAT csv, HEADER true, NULL '', DELIMITER ',')"
        )
    print(f"wrote {HYPER} ({n} rows)")


if WITH_EXTRACT and not _args.reuse_extract:
    write_extract()
with open(OUT, "w", encoding="utf-8", newline="\n") as fh:
    fh.write(workbook)
print(f"wrote {OUT}")
