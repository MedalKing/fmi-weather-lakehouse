"""Gold daily: one row per station and day, aggregated from hourly silver as FMI does.

The thesis used FMI's daily statistics, so each value is aggregated over the window FMI
uses for it. The windows were found empirically, by comparing every candidate window
with FMI's daily data for all stations in 2024 (and Espoo Nuuksio, 2016-2025):

| value       | hourly source            | window for day D            | match with FMI       |
|-------------|--------------------------|-----------------------------|----------------------|
| ``tmax_c``  | max of ``air_temp_max_c`` | D-1 18:00 to D 18:00 UTC    | 99.4 % exact         |
| ``tmin_c``  | min of ``air_temp_min_c`` | D-1 18:00 to D 18:00 UTC    | 99.4 % exact         |
| ``tavg_c``  | mean of ``air_temp_avg_c``| D-1 22:00 to D 22:00 UTC    | mean error 0.11 °C   |
| ``precip_mm``| sum of ``precip_mm``     | D 06:00 to D+1 06:00 UTC    | mean error 0.04 mm   |

The windows are fixed in UTC, so every day is 24 hours (no daylight-saving days). An
hourly value stamped T covers the hour before T, so a window "18:00 to 18:00" holds the
values stamped 19:00 ... 18:00. FMI's daily mean temperature isn't the mean of the
hourly means in any window (it is probably computed from other data); the window above
is the closest. A Finnish calendar day (local midnight to midnight) was the first
choice and is measurably worse: tmax / tmin / tavg / precipitation errors of 0.20 /
0.34 / 0.26 °C / 1.06 mm.

Faulty values: an hour with a ``range:`` flag on any of its temperatures has all three
temperatures left out (the faults in the data come as pairs such as -60.1 / +40.0,
where only one value is out of range; FMI's daily data leaves those hours out too).
Precipitation with a ``range:`` flag is left out. ``consistency:``, ``gap`` and
``stuck:`` flags only mark values as suspect, and the values are used: most
temperature consistency flags are off by 0.1-0.2 °C, and FMI's daily values keep them.

Precipitation codes: FMI's daily data uses -1 for "no precipitation" and 0 for "under
0.1 mm"; the thesis mapped both to 0.0. The hourly data has no such codes (an amount or
0.0), except for one -1 in ten years, which the same rule maps to 0.0.

Coverage: ``minmax_hours`` (hours with both a maximum and a minimum), ``tavg_hours``,
``precip_hours``, ``tavg_18utc_hours`` and ``precip_18utc_hours`` count the valid hours
behind each value (out of 24). Values are computed even from a few hours; users filter
on the counts (the feature table does). ``hours_present`` and ``coverage_pct`` count the
station's hours in the tavg window. A station has a row for every day on which it
reported an hour in the tavg window or any window has a value.

Values as of 18:00 UTC: FMI's windows for tavg (to 22:00 UTC) and precipitation (to
06:00 UTC the next day) end after the next day's tmax window starts (18:00 UTC), so as
inputs for predicting it they contain part of what they predict. ``tavg_18utc_c`` and
``precip_18utc_mm`` are the same values over the tmax / tmin window, which ends at
18:00 UTC; the feature table uses them. In a linear check (all stations, validation
split), FMI's tavg improves next-day tmax predictions from tmin and tmax alone (RMSE
3.090 -> 2.938 °C) only through those overlapping hours: tavg_18utc_c gives 3.089 °C.

    python -m fmi_lakehouse.transforms.gold.daily --silver data/delta/silver \\
        --target data/delta/gold_daily
"""

from __future__ import annotations

import argparse
from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from fmi_lakehouse.transforms.gold import conform, read_table, station_attributes, write_table

HOURS_PER_DAY = 24
NO_PRECIPITATION = -1.0  # FMI's code for "no precipitation" (thesis: mapped to 0.0)

# Hours added to an hourly timestamp before taking its UTC date, per window. A value
# stamped T covers (T - 1 h, T], so the window (D-1 18:00, D 18:00] is the dates of T + 5 h.
MINMAX_SHIFT = 5  # (D-1 18:00, D 18:00]
TAVG_SHIFT = 1  # (D-1 22:00, D 22:00]
PRECIP_SHIFT = -7  # (D 06:00, D+1 06:00]

DAILY_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("date", DateType(), nullable=False),
        StructField("station_name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("region", StringType()),
        StructField("in_station_list", BooleanType()),
        StructField("tmax_c", DoubleType()),
        StructField("tmin_c", DoubleType()),
        StructField("tavg_c", DoubleType()),
        StructField("precip_mm", DoubleType()),
        StructField("minmax_hours", IntegerType(), nullable=False),
        StructField("tavg_hours", IntegerType(), nullable=False),
        StructField("precip_hours", IntegerType(), nullable=False),
        StructField("hours_present", IntegerType(), nullable=False),
        # Mean temperature and precipitation over the tmax / tmin window instead of FMI's:
        # everything known at 18:00 UTC on day D (for forecasting; see the docstring).
        StructField("tavg_18utc_c", DoubleType()),
        StructField("precip_18utc_mm", DoubleType()),
        StructField("tavg_18utc_hours", IntegerType(), nullable=False),
        StructField("precip_18utc_hours", IntegerType(), nullable=False),
        StructField("coverage_pct", DoubleType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
    ]
)
COUNT_COLUMNS = [
    "minmax_hours",
    "tavg_hours",
    "precip_hours",
    "hours_present",
    "tavg_18utc_hours",
    "precip_18utc_hours",
]
STATION_COLUMNS = ["station_name", "latitude", "longitude", "region", "in_station_list"]
TEMP_RANGE_FLAGS = [f"range:{c}" for c in ("air_temp_max_c", "air_temp_min_c", "air_temp_avg_c")]


def window_date(ts_utc: Column, shift_hours: int) -> Column:
    """The UTC date of ts_utc + shift_hours, independent of the session time zone.

    Computed from epoch microseconds, not with to_date, which would use the session time
    zone.
    """
    micros = F.unix_micros(ts_utc) + shift_hours * 3_600_000_000
    return F.date_from_unix_date(F.floor(micros / 86_400_000_000).cast("int"))


def _without(column: str, flags: list[str]) -> Column:
    """The hourly value, or null if any of flags is in qc_flags."""
    bad = F.lit(False)
    for flag in flags:
        bad = bad | F.array_contains("qc_flags", flag)
    return F.when(~bad, F.col(column))


def _precip() -> Column:
    value = F.col("precip_mm")
    return F.when(value == NO_PRECIPITATION, F.lit(0.0)).otherwise(
        _without("precip_mm", ["range:precip_mm"])
    )


def _by_window(
    silver: DataFrame,
    shift: int,
    values: dict[str, Column],
    aggs: list[Column],
    *,
    only_values: bool = True,
) -> DataFrame:
    """values per hour, keyed by the window's date, aggregated with aggs.

    With only_values, hours where all values are null are dropped first, so a window
    with nothing to aggregate doesn't create an empty day.
    """
    keyed = silver.select(
        "fmisid",
        window_date(F.col("ts_utc"), shift).alias("date"),
        *(v.alias(k) for k, v in values.items()),
    )
    if only_values:
        keyed = keyed.where(reduce(or_, (F.col(k).isNotNull() for k in values)))
    return keyed.groupBy("fmisid", "date").agg(*aggs)


def daily_frame(silver: DataFrame) -> DataFrame:
    minmax = _by_window(
        silver,
        MINMAX_SHIFT,
        {
            "tmax": _without("air_temp_max_c", TEMP_RANGE_FLAGS),
            "tmin": _without("air_temp_min_c", TEMP_RANGE_FLAGS),
            "tavg": _without("air_temp_avg_c", TEMP_RANGE_FLAGS),
            "precip": _precip(),
        },
        [
            F.max("tmax").alias("tmax_c"),
            F.min("tmin").alias("tmin_c"),
            # Hours with both: tmax and tmin come from separate hourly parameters.
            F.count(F.when(F.col("tmax").isNotNull() & F.col("tmin").isNotNull(), 1)).alias(
                "minmax_hours"
            ),
            F.round(F.avg("tavg"), 2).alias("tavg_18utc_c"),
            F.count("tavg").alias("tavg_18utc_hours"),
            F.round(F.sum("precip"), 1).alias("precip_18utc_mm"),
            F.count("precip").alias("precip_18utc_hours"),
        ],
    )
    tavg = _by_window(
        silver,
        TAVG_SHIFT,
        {"tavg": _without("air_temp_avg_c", TEMP_RANGE_FLAGS)},
        [
            # Rounded to remove floating-point noise; the hourly values have one decimal.
            F.round(F.avg("tavg"), 2).alias("tavg_c"),
            F.count("tavg").alias("tavg_hours"),
            F.count("*").alias("hours_present"),
        ],
        # Every hour the station reported counts as present, with or without a value.
        only_values=False,
    )
    precip = _by_window(
        silver,
        PRECIP_SHIFT,
        {"precip": _precip()},
        [
            F.round(F.sum("precip"), 1).alias("precip_mm"),
            F.count("precip").alias("precip_hours"),
        ],
    )
    keys = ["fmisid", "date"]
    days = minmax.join(tavg, keys, "full_outer").join(precip, keys, "full_outer")
    days = days.fillna(0, subset=COUNT_COLUMNS)
    days = days.join(F.broadcast(station_attributes(silver, STATION_COLUMNS)), "fmisid", "left")
    days = days.withColumns(
        {
            "coverage_pct": F.round(100 * F.col("hours_present") / HOURS_PER_DAY, 1),
            "year": F.year("date"),
        }
    )
    return conform(days, DAILY_SCHEMA)


def build(spark: SparkSession, silver: str, target: str) -> int:
    """Rebuild the daily table from silver; returns its row count."""
    write_table(daily_frame(read_table(spark, silver)), target, DAILY_SCHEMA, ["year"])
    return read_table(spark, target).count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--silver", default="data/delta/silver", help="Delta path or table")
    parser.add_argument("--target", default="data/delta/gold_daily", help="Delta path or table")
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-gold-daily")
    print(f"{build(spark, args.silver, args.target)} station-days", flush=True)


if __name__ == "__main__":
    main()
