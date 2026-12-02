"""Gold data quality: one row per station and month, from silver's QC flags.

For every station, every month from its first to its last month in silver has a row,
including months in which it reported nothing (``hours_present = 0``), so a silent month
shows up as missing data rather than as no row. Silences before a station's first month or after its
last are not counted: nothing in the data says it was expected to report then.

Columns:
- ``hours_expected``: the hours in the month (UTC, like silver's partitions);
- ``hours_present``, ``coverage_pct``: station-hours in silver, and their share;
- ``temp_hours``, ``precip_hours``: hours with a mean temperature or a precipitation
  amount (null in silver means the station didn't report it);
- ``hours_flagged``, ``flagged_pct``: hours with at least one QC flag, and their share
  of the hours present;
- one count per QC flag, named after the flag with ``:`` as ``_`` (for example
  ``range_air_temp_avg_c``, ``gap``, ``stuck_rel_humidity_avg_pct``).

    python -m fmi_lakehouse.transforms.gold.dq --silver data/delta/silver \\
        --target data/delta/gold_dq
"""

from __future__ import annotations

import argparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from fmi_lakehouse.transforms import quality
from fmi_lakehouse.transforms.gold import conform, read_table, station_attributes, write_table

FLAG_COLUMNS = {flag: flag.replace(":", "_") for flag in quality.ALL_FLAGS}

DQ_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
        StructField("month", IntegerType(), nullable=False),
        StructField("station_name", StringType()),
        StructField("region", StringType()),
        StructField("in_station_list", BooleanType()),
        StructField("hours_expected", IntegerType(), nullable=False),
        StructField("hours_present", IntegerType(), nullable=False),
        StructField("coverage_pct", DoubleType(), nullable=False),
        StructField("temp_hours", IntegerType(), nullable=False),
        StructField("precip_hours", IntegerType(), nullable=False),
        StructField("hours_flagged", IntegerType(), nullable=False),
        StructField("flagged_pct", DoubleType()),  # null when no hours are present
        *(StructField(column, IntegerType(), nullable=False) for column in FLAG_COLUMNS.values()),
    ]
)
COUNT_COLUMNS = [
    "hours_present",
    "temp_hours",
    "precip_hours",
    "hours_flagged",
    *FLAG_COLUMNS.values(),
]


def _month_index() -> Column:
    return F.col("year") * 12 + F.col("month") - 1


def dq_frame(silver: DataFrame) -> DataFrame:
    counts = silver.groupBy("fmisid", "year", "month").agg(
        F.count("*").alias("hours_present"),
        F.count("air_temp_avg_c").alias("temp_hours"),
        F.count("precip_mm").alias("precip_hours"),
        F.count_if(F.size("qc_flags") > 0).alias("hours_flagged"),
        *(
            F.count_if(F.array_contains("qc_flags", flag)).alias(column)
            for flag, column in FLAG_COLUMNS.items()
        ),
    )
    # Every month from each station's first to its last.
    months = (
        counts.groupBy("fmisid")
        .agg(F.min(_month_index()).alias("_first"), F.max(_month_index()).alias("_last"))
        .select("fmisid", F.explode(F.sequence("_first", "_last")).alias("_index"))
        .select(
            "fmisid",
            F.floor(F.col("_index") / 12).cast("int").alias("year"),
            (F.col("_index") % 12 + 1).cast("int").alias("month"),
        )
    )
    stations = station_attributes(silver, ["station_name", "region", "in_station_list"])
    first_day = F.make_date("year", "month", F.lit(1))
    out = (
        months.join(counts, ["fmisid", "year", "month"], "left")
        .fillna(0, subset=COUNT_COLUMNS)
        .join(F.broadcast(stations), "fmisid", "left")
        .withColumn("hours_expected", F.day(F.last_day(first_day)) * 24)
    )
    out = out.withColumns(
        {
            "coverage_pct": F.round(100 * F.col("hours_present") / F.col("hours_expected"), 1),
            "flagged_pct": F.round(
                100 * F.col("hours_flagged") / F.nullif("hours_present", F.lit(0)), 2
            ),
        }
    )
    return conform(out, DQ_SCHEMA)


def build(spark: SparkSession, silver: str, target: str) -> int:
    """Rebuild the DQ summary from silver; returns its row count."""
    write_table(dq_frame(read_table(spark, silver)), target, DQ_SCHEMA, ["year"])
    return read_table(spark, target).count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--silver", default="data/delta/silver", help="Delta path or table")
    parser.add_argument("--target", default="data/delta/gold_dq", help="Delta path or table")
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-gold-dq")
    print(f"{build(spark, args.silver, args.target)} station-months", flush=True)


if __name__ == "__main__":
    main()
