"""Regression check: the pipeline's Espoo Nuuksio days against the thesis dataset.

The thesis (MedalKing/interpretability-regularization-weather) used FMI's daily values
for Espoo Nuuksio, 2016-2025, cleaned into ``nuuksio_daily_clean.csv``. Gold daily
rebuilds them from hourly values over FMI's windows. The fixtures hold Nuuksio's hourly
silver rows and the thesis file (see tests/fixtures/README.md).

Tolerances come from the differences actually found, written down in the README:
- On days with all 24 hours, tmax and tmin are 99.9 % identical and never more than
  0.2 °C off.
- Larger differences (up to 11.7 °C) happen only on days with missing hours, where
  FMI's daily values reflect data that the hourly download doesn't have.
- On a few days FMI's daily value can't come from the hourly values at all (a daily
  maximum below the hourly maximum, a daily minimum above the hourly minimum), so FMI's
  daily product also differs by its own checks or later corrections.
- tavg can't be matched exactly in any window (mean difference 0.10 °C), and
  precipitation sums differ by 0.1-0.3 mm in rounding.
"""

from __future__ import annotations

import gzip
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from fmi_lakehouse.transforms.gold import daily, features

FIXTURES = Path(__file__).parent / "fixtures"
NUUKSIO = 852678
HOURLY_COLUMNS = ["air_temp_max_c", "air_temp_min_c", "air_temp_avg_c", "precip_mm"]
HOURLY_SCHEMA = StructType(
    [
        StructField("ts_utc", StringType()),
        *(StructField(c, DoubleType()) for c in HOURLY_COLUMNS),
        StructField("qc_flags", StringType()),
    ]
)
# Thesis days on which gold daily has no value, per column: the hourly data has no valid
# hour in that value's window (2020-09-24 has 8 hours without any values).
MISSING = {
    "tmax_c": {date(2020, 9, 24)},
    "tmin_c": {date(2020, 9, 24)},
    "tavg_c": {date(2020, 9, 24), date(2024, 5, 15)},
    "precip_mm": {date(2020, 9, 24), date(2023, 5, 13), date(2023, 5, 14), date(2024, 5, 15)},
}
FIRST, LAST = date(2016, 1, 1), date(2025, 12, 31)


def hourly(spark: SparkSession) -> DataFrame:
    """Nuuksio's hourly fixture as silver rows (the columns gold daily reads)."""
    raw = spark.read.csv(str(FIXTURES / "nuuksio_hourly.csv.gz"), header=True, schema=HOURLY_SCHEMA)
    no_flags = F.array().cast("array<string>")
    return raw.select(
        F.lit(NUUKSIO).cast("int").alias("fmisid"),
        # Parsed with its "Z" offset, so the session time zone doesn't matter.
        F.to_timestamp("ts_utc", "yyyy-MM-dd'T'HH:mmXXX").alias("ts_utc"),
        *HOURLY_COLUMNS,
        F.coalesce(F.filter(F.split("qc_flags", ";"), lambda flag: flag != ""), no_flags).alias(
            "qc_flags"
        ),
        F.lit("Espoo Nuuksio").alias("station_name"),
        F.lit(60.291281).alias("latitude"),
        F.lit(24.567815).alias("longitude"),
        F.lit("Espoo").alias("region"),
        F.lit(True).alias("in_station_list"),
    )


@pytest.fixture(scope="module")
def daily_df(spark: SparkSession) -> DataFrame:
    return daily.daily_frame(hourly(spark)).cache()


@pytest.fixture(scope="module")
def ours(daily_df: DataFrame) -> pd.DataFrame:
    return daily_df.toPandas().set_index("date")


@pytest.fixture(scope="module")
def thesis() -> pd.DataFrame:
    with gzip.open(FIXTURES / "nuuksio_daily_clean.csv.gz", "rt") as f:
        t = pd.read_csv(f, parse_dates=["date"])
    t["date"] = t.date.dt.date
    return t.set_index("date")


@pytest.fixture(scope="module")
def joined(ours: pd.DataFrame, thesis: pd.DataFrame) -> pd.DataFrame:
    return ours.join(thesis, how="right")


def test_every_thesis_day_is_there(joined: pd.DataFrame, thesis: pd.DataFrame) -> None:
    assert len(thesis) == 3653
    assert (thesis.index.min(), thesis.index.max()) == (FIRST, LAST)
    assert thesis[["tmax", "tmin", "tavg", "prcp"]].notna().all().all()
    assert joined.hours_present.notna().all()  # gold daily has a row for every day
    for column, days in MISSING.items():
        assert set(joined.index[joined[column].isna()]) == days, column


def _full_day_diff(joined: pd.DataFrame, ours: str, theirs: str, hours: str) -> pd.Series:
    full = joined[joined[hours] == 24]
    diff = (full[ours] - full[theirs]).abs()
    assert diff.notna().all()  # a full day always has a value
    return diff


@pytest.mark.parametrize(("ours_col", "thesis_col"), [("tmax_c", "tmax"), ("tmin_c", "tmin")])
def test_extremes_match_on_full_days(joined: pd.DataFrame, ours_col: str, thesis_col: str) -> None:
    diff = _full_day_diff(joined, ours_col, thesis_col, "minmax_hours")
    assert len(diff) >= 3600
    assert diff.max() <= 0.2 + 1e-9
    assert (diff < 0.05).mean() >= 0.995


@pytest.mark.parametrize(("ours_col", "thesis_col"), [("tmax_c", "tmax"), ("tmin_c", "tmin")])
def test_larger_differences_are_on_days_with_missing_hours(
    joined: pd.DataFrame, ours_col: str, thesis_col: str
) -> None:
    both = joined.dropna(subset=[ours_col, thesis_col])
    assert len(both) == len(joined) - len(MISSING[ours_col])
    diff = (both[ours_col] - both[thesis_col]).abs()
    assert (diff < 0.05).mean() >= 0.99
    assert (both.minmax_hours[diff > 0.2 + 1e-9] < 24).all()


def test_tavg_is_close(joined: pd.DataFrame) -> None:
    diff = _full_day_diff(joined, "tavg_c", "tavg", "tavg_hours")
    assert len(diff) >= 3600
    assert diff.mean() <= 0.12
    assert diff.max() <= 0.8


def test_precipitation_is_close(joined: pd.DataFrame) -> None:
    # The thesis mapped FMI's codes -1 and 0 to 0.0; gold daily sums the hourly amounts.
    diff = _full_day_diff(joined, "precip_mm", "prcp", "precip_hours")
    assert len(diff) >= 3400
    assert diff.max() <= 0.3 + 1e-9
    assert diff.mean() <= 0.05
    assert (diff < 0.05).mean() >= 0.75


def _test_split_scores(days: pd.DataFrame) -> tuple[float, float]:
    """Persistence and linear (thesis inputs) RMSE on the thesis's test split."""
    df = days.reindex(pd.date_range(FIRST, LAST).date).copy()
    df["tmax_next"] = df.tmax.shift(-1)  # on the full calendar: gaps stay gaps
    cols = ["tmin", "tavg", "tmax", "prcp", "dayofyear_sin", "dayofyear_cos"]
    df = df.dropna(subset=[*cols, "tmax_next"])
    index = np.array(df.index)
    train = df[index <= features.TRAIN_END]
    test = df[index > features.VALIDATION_END]
    assert len(train) >= 2540 and len(test) >= 545

    def design(d: pd.DataFrame) -> np.ndarray:
        return np.c_[np.ones(len(d)), d[cols].to_numpy()]

    beta, *_ = np.linalg.lstsq(design(train), train.tmax_next.to_numpy(), rcond=None)
    linear = float(np.sqrt(((design(test) @ beta - test.tmax_next) ** 2).mean()))
    persistence = float(np.sqrt(((test.tmax - test.tmax_next) ** 2).mean()))
    return persistence, linear


def test_baselines_match_the_thesis(ours: pd.DataFrame, thesis: pd.DataFrame) -> None:
    # The plan's sanity numbers for Nuuksio: persistence 2.64 °C, linear 2.31 °C.
    thesis_scores = _test_split_scores(thesis)
    assert thesis_scores == pytest.approx((2.645, 2.315), abs=0.001)
    rebuilt = ours.rename(
        columns={"tmax_c": "tmax", "tmin_c": "tmin", "tavg_c": "tavg", "precip_mm": "prcp"}
    )
    rebuilt[["dayofyear_sin", "dayofyear_cos"]] = thesis[["dayofyear_sin", "dayofyear_cos"]]
    persistence, linear = _test_split_scores(rebuilt)
    assert persistence == pytest.approx(thesis_scores[0], abs=0.01)
    assert linear == pytest.approx(thesis_scores[1], abs=0.03)


def test_feature_rows(daily_df: DataFrame, ours: pd.DataFrame, thesis: pd.DataFrame) -> None:
    rows = features.features_frame(daily_df).toPandas().set_index("date")
    # 3,652 thesis days with a next day, less the days below 20 hours (or before one).
    # 2016-01-01 has 19 hours (the data starts at 00:00 UTC, inside its 18-18 window), and
    # 2025-12-31 has no row: its next day, 2026-01-01, is only partly in the data.
    assert (rows.index.min(), rows.index.max()) == (date(2016, 1, 2), date(2025, 12, 30))
    assert len(rows) == 3638
    assert rows.split.value_counts().to_dict() == {"train": 2545, "validation": 544, "test": 549}

    j = rows.join(thesis[["dayofyear_sin", "dayofyear_cos"]], rsuffix="_thesis")
    assert np.allclose(j.dayofyear_sin, j.dayofyear_sin_thesis)
    assert np.allclose(j.dayofyear_cos, j.dayofyear_cos_thesis)

    calendar = pd.date_range(FIRST, LAST).date
    target = thesis.tmax.reindex(calendar).shift(-1).reindex(rows.index)
    assert target.notna().all()
    diff = (rows.tmax_next_c - target).abs()
    # The same rule as for the daily values: within 0.2 °C when the next day has all
    # 24 hours; larger differences only when it doesn't.
    next_hours = ours.minmax_hours.reindex(calendar).shift(-1).reindex(rows.index)
    assert diff[next_hours == 24].max() <= 0.2 + 1e-9
    assert (next_hours[diff > 0.2 + 1e-9] < 24).all()
    assert (diff < 0.05).mean() >= 0.99
