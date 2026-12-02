"""Data-quality flags for silver: range, consistency, gaps and stuck sensors.

Flags are added as columns; no row is removed:
- ``hours_since_previous``: hours since the station's previous row (null for its first).
- ``qc_flags``: the checks the row fails, e.g. ``["range:air_temp_avg_c", "gap"]``. An
  empty array means the row passed every check.

Checks:
- ``range:<column>``: the value is outside RANGES.
- ``consistency:<measure>``: the hour's minimum > mean, mean > maximum, or
  minimum > maximum.
- ``gap``: more than one hour since the station's previous row.
- ``stuck:<column>``: the same value in STUCK_HOURS[column] or more consecutive hours.
  Values that legitimately persist (calm wind, saturated air) don't count.

The gap and stuck checks look across rows, so they need the hours before the ones being
flagged: pass them as ``context``. Silver passes the previous month; only each station's
last LOOKBACK_ROWS rows of it are used. Two limits follow from looking back one month:
- a station silent for a whole calendar month has ``hours_since_previous = null`` (no
  ``gap`` flag) at its first row after the silence, like a new station;
- a stuck run that crosses into a new month flags only the new month's part: the
  previous month was written before the run was long enough, and is not rewritten.
"""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

# Valid ranges, inclusive. Physical limits where they exist; otherwise Finland's records
# with a margin, from FMI's weather records (https://en.ilmatieteenlaitos.fi/weather-records,
# page dated 21.2.2025):
# - temperature: -51.5 °C (Kittilä Pokka, 28.1.1999) and +37.2 °C (Liperi, 29.7.2010)
# - mean wind speed: 33.5 m/s (Rauma Kylmäpihlaja, 1.11.2024)
# - air pressure: 940.0 hPa (Rauma Kuuskajaskari, 27.2.1990) and 1066 hPa (Helsinki,
#   22.1.1907)
# - precipitation: no hourly record is listed; the 24-hour record, 198.4 mm (Espoo Lahnus,
#   21.7.1944), bounds any hour.
RANGES: dict[str, tuple[float, float | None]] = {
    "air_temp_avg_c": (-55.0, 40.0),
    "air_temp_max_c": (-55.0, 40.0),
    "air_temp_min_c": (-55.0, 40.0),
    "rel_humidity_avg_pct": (0.0, 100.0),
    "wind_speed_avg_ms": (0.0, 40.0),
    "wind_speed_max_ms": (0.0, 40.0),
    "wind_speed_min_ms": (0.0, 40.0),
    "wind_dir_avg_deg": (0.0, 360.0),
    "precip_mm": (0.0, 200.0),
    "precip_intensity_max_mmh": (0.0, None),  # no record to bound it; only non-negative
    "pressure_avg_hpa": (930.0, 1075.0),
    "present_weather_code": (0.0, 99.0),  # WMO code table 4680
}

# (name, min column, mean column, max column)
CONSISTENCY = (
    ("air_temp", "air_temp_min_c", "air_temp_avg_c", "air_temp_max_c"),
    ("wind_speed", "wind_speed_min_ms", "wind_speed_avg_ms", "wind_speed_max_ms"),
)

# Hours of the same value before a row is flagged as stuck. Judgment, not from a source:
# at 0.1 resolution, temperature and pressure normally change within a few hours. Checked
# against the flag rates on the full dataset (issue #13).
STUCK_HOURS = {
    "air_temp_avg_c": 6,
    "pressure_avg_hpa": 6,
    "wind_speed_avg_ms": 6,
    "wind_dir_avg_deg": 6,
    "rel_humidity_avg_pct": 12,
}
# Values that can last for hours without a fault: calm wind, and near-saturated air. On
# 44 months of data, humidity stuck at 92-99 % made up most stuck-humidity flags (3-4 %
# of rows in Nov-Jan, mostly fell-top stations in cloud), so humidity from 95 % up is
# exempt, not only 100 %.
STUCK_EXEMPT: dict[str, Callable[[Column], Column]] = {
    "wind_speed_avg_ms": lambda v: v == 0.0,
    "wind_dir_avg_deg": lambda v: v == 0.0,
    # Bounded at 100: a sensor stuck above 100 % is still a stuck sensor.
    "rel_humidity_avg_pct": lambda v: v.between(95.0, 100.0),
}
# Rows of context needed per station: enough for the longest stuck run before the first
# flagged row (and the latest row, for the gap).
LOOKBACK_ROWS = max(STUCK_HOURS.values()) - 1

# Every flag add_flags can produce, in a fixed order (for reports with a column per flag).
ALL_FLAGS = (
    *(f"range:{column}" for column in RANGES),
    *(f"consistency:{name}" for name, *_ in CONSISTENCY),
    "gap",
    *(f"stuck:{column}" for column in STUCK_HOURS),
)


def _flag(condition: Column, name: str) -> Column:
    return F.when(condition, F.lit(name))


def range_flags() -> list[Column]:
    flags = []
    for column, (low, high) in RANGES.items():
        value = F.col(column)
        outside = value < low if high is None else (value < low) | (value > high)
        flags.append(_flag(outside, f"range:{column}"))
    return flags


def consistency_flags() -> list[Column]:
    return [
        _flag(
            (F.col(lo) > F.col(mean)) | (F.col(mean) > F.col(hi)) | (F.col(lo) > F.col(hi)),
            f"consistency:{name}",
        )
        for name, lo, mean, hi in CONSISTENCY
    ]


def _starts_run(column: str) -> Column:
    """True where a new run of equal values starts: a change, a missing hour, or a null."""
    value, previous = F.col(column), F.col(f"_prev_{column}")
    hours = F.col("hours_since_previous")
    return value.isNull() | previous.isNull() | (value != previous) | hours.isNull() | (hours != 1)


def _stuck_flag(column: str) -> Column:
    value = F.col(column)
    stuck = value.isNotNull() & (F.col(f"_run_len_{column}") >= STUCK_HOURS[column])
    exempt = STUCK_EXEMPT.get(column)
    if exempt is not None:
        stuck = stuck & ~exempt(value)
    return _flag(stuck, f"stuck:{column}")


def add_flags(rows: DataFrame, context: DataFrame | None = None) -> DataFrame:
    """rows with hours_since_previous and qc_flags added.

    context holds earlier rows of the same stations (same columns as rows), used by the
    gap and stuck checks and not returned. Only its last LOOKBACK_ROWS rows per station
    are used.
    """
    marked = rows.withColumn("_context", F.lit(False))
    if context is not None:
        latest_first = Window.partitionBy("fmisid").orderBy(F.desc("ts_utc"))
        tail = (
            context.select(*rows.columns)
            .withColumn("_n", F.row_number().over(latest_first))
            .where(F.col("_n") <= LOOKBACK_ROWS)
            .drop("_n")
        )
        marked = marked.unionByName(tail.withColumn("_context", F.lit(True)))

    # Three passes, each with one window spec, so Spark sorts by (fmisid, ts_utc) once
    # rather than once per stuck column.
    by_time = Window.partitionBy("fmisid").orderBy("ts_utc")
    epoch = F.col("ts_utc").cast("long")
    # 1. The previous row's timestamp and values.
    df = marked.withColumns(
        {
            "hours_since_previous": ((epoch - F.lag(epoch).over(by_time)) / 3600).cast("int"),
            **{f"_prev_{c}": F.lag(c).over(by_time) for c in STUCK_HOURS},
        }
    )
    # 2. A run id per stuck column: the number of run starts so far.
    running = by_time.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    df = df.withColumns(
        {f"_run_{c}": F.sum(_starts_run(c).cast("int")).over(running) for c in STUCK_HOURS}
    )
    # 3. The length of each row's run.
    df = df.withColumns(
        {
            f"_run_len_{c}": F.count("*").over(Window.partitionBy("fmisid", f"_run_{c}"))
            for c in STUCK_HOURS
        }
    )

    flags = [
        *range_flags(),
        *consistency_flags(),
        _flag(F.col("hours_since_previous") > 1, "gap"),
        *(_stuck_flag(c) for c in STUCK_HOURS),
    ]
    helper = [c for c in df.columns if c.startswith(("_prev_", "_run_"))]
    return (
        df.where(~F.col("_context"))
        .withColumn("qc_flags", F.array_compact(F.array(*flags)))
        .drop("_context", *helper)
    )


def flag_counts(df: DataFrame) -> DataFrame:
    """Rows per flag (and the total row count as ``rows``), for reporting."""
    total = df.select(F.lit("rows").alias("flag"), F.count("*").alias("count"))
    per_flag = df.select(F.explode("qc_flags").alias("flag")).groupBy("flag").count()
    return total.unionByName(per_flag).orderBy(F.desc("count"))
