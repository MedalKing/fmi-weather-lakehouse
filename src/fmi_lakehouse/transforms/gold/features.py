"""Gold features: next-day maximum temperature for every station, from data known in time.

The thesis (MedalKing/interpretability-regularization-weather, ``src/data_loading.py`` and
``src/training.py``) predicted the next day's tmax at one station (Espoo Nuuksio) from
the same day's tmin, tavg, tmax and precipitation and the day of year as sine and cosine.
This table has those inputs for every station, plus lags and rolling means, and the same
train / validation / test split, with one deliberate difference in how two inputs are
computed.

One row per station and day d, with the target ``tmax_next_c``: FMI's tmax of day d + 1,
the highest temperature from 18:00 UTC on day d to 18:00 UTC on day d + 1.

Inputs are as of 18:00 UTC on day d, when the target's window starts. tmin and tmax are
FMI's (their window ends at 18:00 UTC). tavg and precipitation are not: FMI's windows for
them end at 22:00 UTC and at 06:00 UTC on day d + 1, inside the target's window, so the
thesis inputs (FMI's daily values) contained part of what they predict. Here they are
``tavg_18utc_c`` and ``precip_18utc_mm`` from gold daily, over the same 18-18 UTC window
as tmin and tmax. The overlap is worth measuring before dropping it: in a linear model
(fitted on the training split, scored on validation; the rows with precipitation in
both windows, 405,190 in all splits),
FMI's tavg lowers the RMSE from 3.090 °C (tmin, tmax and day of year) to 2.938 °C, and
the 18 UTC tavg only to 3.089 °C; for Nuuksio the thesis inputs give 2.459 °C and these
2.599 °C. The thesis inputs look about 5 % better than they are, so results on this
table are not directly comparable with the thesis's; the Nuuksio check (#17) compares
the daily values themselves, from gold daily.

Rows are kept when day d has tmin, tavg and tmax and day d + 1 has tmax. Precipitation
may be null: about 40 % of the rows have none, mostly from stations without a rain gauge.

Only well-covered days are used, as inputs or as targets: each daily value counts when
at least MIN_HOURS of the 24 hours behind it are valid. Other values count as missing.
Checked against FMI's daily data (all stations, 2024): with 19 or more hours, tmax
differs from FMI's by under 0.1 °C on average; with 16-18 hours by 0.3 °C, and with
6-12 hours by 1.3 °C.

Lags and rolling windows are over calendar days, not rows: a lag of one day is the day
before, and null if that day is missing. A rolling mean over k days is null unless all k
days are there. So a gap in a station's record never makes an older day look like
yesterday, and windows never cross from one station to another (they are partitioned
by station).

The lags and windows are a judgment (the plan asks for lags and rolling means but
doesn't fix them): yesterday's and the day before's tmax, yesterday's tavg, the 3- and
7-day mean tavg, the 7-day mean tmax and the 7-day precipitation total, each ending on
day d. They add little in a linear model on the 18 UTC inputs without precipitation (so
that stations without a rain gauge count), over the rows that have every lag and window:
validation RMSE 2.973 -> 2.967 °C over all stations, 2.602 -> 2.599 °C for Nuuksio
(these rows and inputs differ from the check above, hence the different baselines);
tomorrow's tmax repeating today's gives 3.108 °C; they are cheap, and a non-linear model
may use them better.

Split: the thesis split Nuuksio's rows in time order, 70 / 15 / 15 % (2,556 / 547 / 549
rows of 2016-01-01 ... 2025-12-30, no days missing). Fixed dates give the same split for
every station: train up to TRAIN_END, validation up to VALIDATION_END, test up to
TEST_END. Kept on its merits, not only for the thesis: a split in time is what a forecast
faces, and validation and test each span 18 months, so every season is in both. Days
after TEST_END, which the monthly job keeps adding, are ``recent``: the test set stays
the thesis's, so results on it don't change as data arrives.

    python -m fmi_lakehouse.transforms.gold.features --daily data/delta/gold_daily \\
        --target data/delta/gold_features
"""

from __future__ import annotations

import argparse
import math
from collections.abc import Callable
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from fmi_lakehouse.transforms.gold import read_table, write_table

MIN_HOURS = 20  # of 24: 80 %, rounded up
TRAIN_END = date(2022, 12, 30)
VALIDATION_END = date(2024, 6, 29)
TEST_END = date(2025, 12, 30)  # the thesis's last row; later days are "recent"

# column: (source, offset in days from day d)
LAGS = {
    "tmax_lag1_c": ("tmax", -1),
    "tmax_lag2_c": ("tmax", -2),
    "tavg_lag1_c": ("tavg", -1),
}
# column: (source, days ending on day d, aggregate); all of the days must be there
ROLLING: dict[str, tuple[str, int, Callable[[str], Column]]] = {
    "tavg_mean_3d_c": ("tavg", 3, F.avg),
    "tavg_mean_7d_c": ("tavg", 7, F.avg),
    "tmax_mean_7d_c": ("tmax", 7, F.avg),
    "precip_sum_7d_mm": ("precip", 7, F.sum),
}

_double = DoubleType()
FEATURES_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("date", DateType(), nullable=False),
        StructField("station_name", StringType()),
        StructField("region", StringType()),
        StructField("latitude", _double),
        StructField("longitude", _double),
        # The thesis inputs, as of 18:00 UTC: tavg_c and precip_mm are gold daily's
        # tavg_18utc_c and precip_18utc_mm, not FMI's daily values (see the docstring).
        StructField("tmin_c", _double, nullable=False),
        StructField("tavg_c", _double, nullable=False),
        StructField("tmax_c", _double, nullable=False),
        StructField("precip_mm", _double),
        StructField("dayofyear_sin", _double, nullable=False),
        StructField("dayofyear_cos", _double, nullable=False),
        # Lags and rolling windows.
        *(StructField(name, _double) for name in LAGS),
        *(StructField(name, _double) for name in ROLLING),
        # The target.
        StructField("tmax_next_c", _double, nullable=False),
        StructField("split", StringType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
    ]
)


def _covered(value: str, hours: str) -> Column:
    return F.when(F.col(hours) >= MIN_HOURS, F.col(value))


def split_of(day: Column) -> Column:
    return (
        F.when(day <= F.lit(TRAIN_END), "train")
        .when(day <= F.lit(VALIDATION_END), "validation")
        .when(day <= F.lit(TEST_END), "test")
        .otherwise("recent")
    )


def features_frame(daily: DataFrame) -> DataFrame:
    days = daily.select(
        "fmisid",
        "date",
        "station_name",
        "region",
        "latitude",
        "longitude",
        F.unix_date("date").alias("_day"),
        _covered("tmin_c", "minmax_hours").alias("tmin"),
        _covered("tavg_18utc_c", "tavg_18utc_hours").alias("tavg"),
        _covered("tmax_c", "minmax_hours").alias("tmax"),
        _covered("precip_18utc_mm", "precip_18utc_hours").alias("precip"),
    )
    by_day = Window.partitionBy("fmisid").orderBy("_day")

    def at(column: str, offset: int) -> Column:
        # The value on day d + offset, or null if that day is missing. One row per day, so
        # the window holds at most one row.
        return F.max(column).over(by_day.rangeBetween(offset, offset))

    def rolling(column: str, k: int, agg: Callable[[str], Column]) -> Column:
        window = by_day.rangeBetween(-(k - 1), 0)
        return F.when(F.count(column).over(window) == k, agg(column).over(window))

    # (dayofyear - 1) / 365.25, as in the thesis.
    angle = 2 * math.pi * (F.dayofyear("date") - 1) / 365.25
    out = days.withColumns(
        {
            "dayofyear_sin": F.sin(angle),
            "dayofyear_cos": F.cos(angle),
            **{name: at(col, off) for name, (col, off) in LAGS.items()},
            **{name: rolling(col, k, agg) for name, (col, k, agg) in ROLLING.items()},
            "tmax_next_c": at("tmax", 1),
        }
    )
    out = out.where(
        F.col("tmin").isNotNull()
        & F.col("tavg").isNotNull()
        & F.col("tmax").isNotNull()
        & F.col("tmax_next_c").isNotNull()
    )
    return out.select(
        "fmisid",
        "date",
        "station_name",
        "region",
        "latitude",
        "longitude",
        F.col("tmin").alias("tmin_c"),
        F.col("tavg").alias("tavg_c"),
        F.col("tmax").alias("tmax_c"),
        F.col("precip").alias("precip_mm"),
        "dayofyear_sin",
        "dayofyear_cos",
        *LAGS,
        *(F.round(name, 2).alias(name) for name in ROLLING),
        "tmax_next_c",
        split_of(F.col("date")).alias("split"),
        F.year("date").alias("year"),
    )


def build(spark: SparkSession, daily: str, target: str) -> int:
    """Rebuild the feature table from gold_daily; returns its row count."""
    df = features_frame(read_table(spark, daily))
    write_table(df, target, FEATURES_SCHEMA, ["year"])
    return read_table(spark, target).count()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--daily", default="data/delta/gold_daily", help="Delta path or table")
    parser.add_argument("--target", default="data/delta/gold_features", help="Delta path or table")
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-gold-features")
    print(f"{build(spark, args.daily, args.target)} rows", flush=True)


if __name__ == "__main__":
    main()
