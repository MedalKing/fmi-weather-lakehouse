"""Regression check: the pipeline's Espoo Nuuksio days against the thesis dataset.

The thesis (MedalKing/interpretability-regularization-weather) used FMI's daily values
for Espoo Nuuksio, 2016-2025, cleaned into ``nuuksio_daily_clean.csv``. Gold daily
rebuilds them from hourly values over FMI's windows. The fixtures hold Nuuksio's hourly
silver rows and the thesis file (see tests/fixtures/README.md).

Tolerances come from the differences actually found, written down in the README:
- On days with all 24 hours, tmax and tmin are 99.9 % identical and never more than
  0.2 °C off (FMI's daily extremes come from finer data than the hourly extremes).
- Larger differences (up to 11.7 °C) happen only on days with missing hours: FMI's daily
  values are computed from data that the hourly download doesn't have.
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

from fmi_lakehouse.transforms.gold import daily, features

FIXTURES = Path(__file__).parent / "fixtures"
NUUKSIO = 852678
# The one thesis day without any temperature in the hourly data (8 hours, no values).
MISSING_DAYS = {date(2020, 9, 24)}
HOURLY_COLUMNS = ["air_temp_max_c", "air_temp_min_c", "air_temp_avg_c", "precip_mm"]


def hourly(spark: SparkSession) -> DataFrame:
    """Nuuksio's hourly fixture as silver rows (the columns gold daily reads)."""
    with gzip.open(FIXTURES / "nuuksio_hourly.csv.gz", "rt") as f:
        csv = pd.read_csv(f, dtype={"qc_flags": "string"})
    csv["qc_flags"] = csv.qc_flags.fillna("")
    raw = spark.createDataFrame(csv.astype(object).where(csv.notna(), None))
    return raw.select(
        F.lit(NUUKSIO).cast("int").alias("fmisid"),
        # Parsed with its "Z" offset, so the session time zone doesn't matter.
        F.to_timestamp("ts_utc", "yyyy-MM-dd'T'HH:mmXXX").alias("ts_utc"),
        *(F.col(c).cast("double").alias(c) for c in HOURLY_COLUMNS),
        F.filter(F.split("qc_flags", ";"), lambda flag: flag != "").alias("qc_flags"),
        F.lit("Espoo Nuuksio").alias("station_name"),
        F.lit(60.291281).alias("latitude"),
        F.lit(24.567815).alias("longitude"),
        F.lit("Espoo").alias("region"),
        F.lit(True).alias("in_station_list"),
    )


@pytest.fixture(scope="module")
def ours(spark: SparkSession) -> pd.DataFrame:
    days = daily.daily_frame(hourly(spark)).toPandas()
    return days.set_index("date")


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
    assert len(thesis) == 3653  # 2016-01-01 ... 2025-12-31
    assert set(joined.index[joined.tmax_c.isna()]) == MISSING_DAYS


@pytest.mark.parametrize(("ours_col", "thesis_col"), [("tmax_c", "tmax"), ("tmin_c", "tmin")])
def test_extremes_match_on_full_days(joined: pd.DataFrame, ours_col: str, thesis_col: str) -> None:
    full = joined[joined.minmax_hours == 24]
    diff = (full[ours_col] - full[thesis_col]).abs()
    assert len(full) >= 3600
    assert diff.max() <= 0.2 + 1e-9
    assert (diff < 0.05).mean() >= 0.995


@pytest.mark.parametrize(("ours_col", "thesis_col"), [("tmax_c", "tmax"), ("tmin_c", "tmin")])
def test_larger_differences_are_on_days_with_missing_hours(
    joined: pd.DataFrame, ours_col: str, thesis_col: str
) -> None:
    both = joined.dropna(subset=[ours_col, thesis_col])
    diff = (both[ours_col] - both[thesis_col]).abs()
    assert (diff < 0.05).mean() >= 0.99
    assert (both.minmax_hours[diff > 0.2 + 1e-9] < 24).all()


def test_tavg_is_close(joined: pd.DataFrame) -> None:
    full = joined[joined.tavg_hours == 24]
    diff = (full.tavg_c - full.tavg).abs()
    assert diff.mean() <= 0.12
    assert diff.max() <= 0.8


def test_precipitation_is_close(joined: pd.DataFrame) -> None:
    # The thesis mapped FMI's codes -1 and 0 to 0.0; gold daily sums the hourly amounts.
    full = joined[joined.precip_hours == 24]
    diff = (full.precip_mm - full.prcp).abs()
    assert diff.max() <= 0.3 + 1e-9
    assert diff.mean() <= 0.05
    assert (diff < 0.05).mean() >= 0.75


def _test_split_scores(days: pd.DataFrame) -> tuple[float, float]:
    """Persistence and linear (thesis inputs) RMSE on the thesis's test split."""
    df = days.reindex(pd.date_range("2016-01-01", "2025-12-31").date).copy()
    df["tmax_next"] = df.tmax.shift(-1)
    cols = ["tmin", "tavg", "tmax", "prcp", "dayofyear_sin", "dayofyear_cos"]
    df = df.dropna(subset=[*cols, "tmax_next"])
    index = np.array(df.index)
    train = df[index <= features.TRAIN_END]
    test = df[index > features.VALIDATION_END]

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


def test_feature_rows(spark: SparkSession, thesis: pd.DataFrame) -> None:
    rows = features.features_frame(daily.daily_frame(hourly(spark))).toPandas()
    rows = rows[rows.date <= date(2025, 12, 30)].set_index("date")
    # 3,652 thesis rows (every day with a next day), less the days below 20 hours.
    assert len(rows) == 3638
    assert rows.split.value_counts().to_dict() == {"train": 2545, "validation": 544, "test": 549}
    j = rows.join(thesis[["dayofyear_sin", "dayofyear_cos"]], rsuffix="_thesis")
    assert np.allclose(j.dayofyear_sin, j.dayofyear_sin_thesis)
    assert np.allclose(j.dayofyear_cos, j.dayofyear_cos_thesis)
    target = thesis.tmax.shift(-1).reindex(rows.index)
    assert ((rows.tmax_next_c - target).abs() < 0.05).mean() >= 0.99
