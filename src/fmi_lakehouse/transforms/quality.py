"""Data-quality flags for silver: range, consistency, gaps and stuck sensors.

Flags are added as columns; no row is removed:
- ``hours_since_previous``: hours since the station's previous row (null for its first).
- ``qc_flags``: the checks the row fails, e.g. ``["range:air_temp_avg_c", "gap"]``. An
  empty array means the row passed every check.

Checks:
- ``range:<column>``: the value is outside RANGES.
- ``consistency:<measure>``: the hour's minimum > mean or mean > maximum.
- ``gap``: more than one hour since the station's previous row.
- ``stuck:<column>``: the same value in STUCK_HOURS[column] or more consecutive hours.
  Values that legitimately persist (calm wind, saturated air) don't count.

The gap and stuck checks look across rows, so they need the hours before the ones being
flagged: pass them as ``context`` (silver uses the previous month).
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
    "rel_humidity_avg_pct": lambda v: v >= 95.0,
}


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
        _flag((F.col(lo) > F.col(mean)) | (F.col(mean) > F.col(hi)), f"consistency:{name}")
        for name, lo, mean, hi in CONSISTENCY
    ]


def _with_stuck_run(df: DataFrame, column: str) -> tuple[DataFrame, Column]:
    """Add the length of the run of equal values each row belongs to; return the flag."""
    by_time = Window.partitionBy("fmisid").orderBy("ts_utc")
    value = F.col(column)
    exempt = STUCK_EXEMPT.get(column)
    # A new run starts at a different value, after a missing hour, or at a null.
    starts_run = (
        value.isNull()
        | (F.col("hours_since_previous") != 1)
        | F.col("hours_since_previous").isNull()
        | (value != F.lag(column).over(by_time))
        | F.lag(column).over(by_time).isNull()
    )
    run_id, run_len = f"_run_{column}", f"_run_len_{column}"
    df = df.withColumn(run_id, F.sum(starts_run.cast("int")).over(by_time))
    df = df.withColumn(run_len, F.count("*").over(Window.partitionBy("fmisid", run_id)))
    stuck = value.isNotNull() & (F.col(run_len) >= STUCK_HOURS[column])
    if exempt is not None:
        stuck = stuck & ~exempt(value)
    return df, _flag(stuck, f"stuck:{column}")


def add_flags(rows: DataFrame, context: DataFrame | None = None) -> DataFrame:
    """rows with hours_since_previous and qc_flags added.

    context holds earlier rows of the same stations (same columns as rows), used by the
    gap and stuck checks and not returned.
    """
    marked = rows.withColumn("_context", F.lit(False))
    if context is not None:
        marked = marked.unionByName(
            context.select(*rows.columns).withColumn("_context", F.lit(True))
        )

    by_time = Window.partitionBy("fmisid").orderBy("ts_utc")
    seconds = F.col("ts_utc").cast("long") - F.lag(F.col("ts_utc").cast("long")).over(by_time)
    df = marked.withColumn("hours_since_previous", (seconds / 3600).cast("int"))

    flags = [*range_flags(), *consistency_flags(), _flag(F.col("hours_since_previous") > 1, "gap")]
    for column in STUCK_HOURS:
        df, flag = _with_stuck_run(df, column)
        flags.append(flag)

    helper = [c for c in df.columns if c.startswith("_run")]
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
