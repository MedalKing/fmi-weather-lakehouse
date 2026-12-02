"""Gold daily: one row per station and local day, aggregated from hourly silver.

Day boundary: the local calendar day in Finland (Europe/Helsinki), as in the thesis,
whose daily data came with local dates. A local day is 23, 24 or 25 hours long, so
coverage is measured against that day's actual length (``hours_expected``).

Values per day, from the hourly silver columns:
- ``tmax_c``: the highest hourly maximum (``air_temp_max_c``);
- ``tmin_c``: the lowest hourly minimum (``air_temp_min_c``);
- ``tavg_c``: the mean of the hourly means (``air_temp_avg_c``);
- ``precip_mm``: the sum of the hourly amounts (``precip_mm``).

FMI's own daily statistics are computed differently (for example over other periods),
so these values can differ slightly from the daily data the thesis used; the Nuuksio
check (issue #17) measures by how much.

Hourly values with a ``range:`` or ``consistency:`` flag are left out: they are sensor
errors, not weather. A temperature fault drops all three temperatures of that hour: the
faulty readings in the data come as pairs such as -60.1 / +40.0, where only one of the
two is out of range. Other flags (``gap``, ``stuck:``) only mark values as suspect, so
those values are used. Each aggregate has a
count of the hours it used, and ``coverage_pct`` / ``temp_coverage_pct`` give the share
of the day's hours; values are computed even from a few hours, and users filter on
coverage (the feature table does).

Precipitation codes: FMI's daily data uses -1 for "no precipitation" and 0 for "under
0.1 mm"; the thesis mapped both to 0.0. The hourly data has no such codes (an amount or
0.0), except for one -1 in ten years, which the same rule maps to 0.0.

A station has a row for every local day on which it reported at least one hour.

    python -m fmi_lakehouse.transforms.gold.daily --silver data/delta/silver \\
        --target data/delta/gold_daily
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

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

from fmi_lakehouse.transforms.gold import read_table, write_table

LOCAL_TZ = "Europe/Helsinki"
NO_PRECIPITATION = -1.0  # FMI's code for "no precipitation" (thesis: mapped to 0.0)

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
        StructField("hours_expected", IntegerType(), nullable=False),
        StructField("hours_present", IntegerType(), nullable=False),
        StructField("temp_hours", IntegerType(), nullable=False),
        StructField("precip_hours", IntegerType(), nullable=False),
        StructField("coverage_pct", DoubleType(), nullable=False),
        StructField("temp_coverage_pct", DoubleType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
    ]
)


def local_date(ts_utc: Column) -> Column:
    """The Finnish calendar date of a UTC timestamp, independent of the session time zone.

    from_utc_timestamp shifts the instant by Helsinki's offset at that moment; the date is
    then taken from epoch microseconds, not with to_date, which would use the session
    time zone.
    """
    shifted = F.unix_micros(F.from_utc_timestamp(ts_utc, LOCAL_TZ))
    return F.date_from_unix_date(F.floor(shifted / 86_400_000_000).cast("int"))


def day_lengths(spark: SparkSession, first: date, last: date) -> DataFrame:
    """(date, hours_expected) for each local day from first to last: 23, 24 or 25."""
    tz, utc = ZoneInfo(LOCAL_TZ), ZoneInfo("UTC")

    def start(d: date) -> datetime:
        return datetime(d.year, d.month, d.day, tzinfo=tz).astimezone(utc)

    rows, d = [], first
    while d <= last:
        nxt = d + timedelta(days=1)
        rows.append((d, int((start(nxt) - start(d)).total_seconds() // 3600)))
        d = nxt
    return spark.createDataFrame(rows, "date date, hours_expected int")


def _valid(column: str, *flags: str) -> Column:
    """The hourly value, or null if any of flags is in qc_flags."""
    bad = F.lit(False)
    for flag in flags:
        bad = bad | F.array_contains("qc_flags", flag)
    return F.when(~bad, F.col(column))


def _precip() -> Column:
    value = F.col("precip_mm")
    return F.when(value == NO_PRECIPITATION, F.lit(0.0)).otherwise(
        _valid("precip_mm", "range:precip_mm")
    )


TEMP_COLUMNS = (("air_temp_max_c", "tmax"), ("air_temp_min_c", "tmin"), ("air_temp_avg_c", "tavg"))
TEMP_FLAGS = (*(f"range:{c}" for c, _ in TEMP_COLUMNS), "consistency:air_temp")
STATION_COLUMNS = ["station_name", "latitude", "longitude", "region", "in_station_list"]


def daily_frame(spark: SparkSession, silver: DataFrame) -> DataFrame:
    hourly = silver.select(
        "fmisid",
        local_date(F.col("ts_utc")).alias("date"),
        *(_valid(c, *TEMP_FLAGS).alias(alias) for c, alias in TEMP_COLUMNS),
        _precip().alias("precip"),
    )
    days = hourly.groupBy("fmisid", "date").agg(
        F.max("tmax").alias("tmax_c"),
        F.min("tmin").alias("tmin_c"),
        # Rounded to remove floating-point noise (sums like 87.69999999999999); the hourly
        # values have one decimal.
        F.round(F.avg("tavg"), 2).alias("tavg_c"),
        F.round(F.sum("precip"), 1).alias("precip_mm"),
        F.count("*").cast("int").alias("hours_present"),
        F.count("tavg").cast("int").alias("temp_hours"),
        F.count("precip").cast("int").alias("precip_hours"),
    )
    # Station attributes are joined after aggregating, not aggregated with max(): string
    # aggregates make Spark fall back to a sort-based aggregation, which ran out of memory
    # on the full dataset with the default 1 GB heap.
    stations = silver.select("fmisid", *STATION_COLUMNS).distinct()
    days = days.join(F.broadcast(stations), "fmisid", "left")
    # From silver's timestamps rather than from days, which would compute the aggregation
    # twice.
    bounds = silver.agg(local_date(F.min("ts_utc")), local_date(F.max("ts_utc"))).first()
    if bounds[0] is None:
        lengths = spark.createDataFrame([], "date date, hours_expected int")
    else:
        lengths = day_lengths(spark, bounds[0], bounds[1])
    days = days.join(F.broadcast(lengths), "date")
    return days.withColumns(
        {
            "coverage_pct": F.round(100 * F.col("hours_present") / F.col("hours_expected"), 1),
            "temp_coverage_pct": F.round(100 * F.col("temp_hours") / F.col("hours_expected"), 1),
            "year": F.year("date"),
        }
    ).select(*DAILY_SCHEMA.fieldNames())


def build(spark: SparkSession, silver: str, target: str) -> int:
    """Rebuild the daily table from silver; returns its row count."""
    write_table(daily_frame(spark, read_table(spark, silver)), target, DAILY_SCHEMA, ["year"])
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
