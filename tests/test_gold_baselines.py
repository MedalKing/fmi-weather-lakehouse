import math
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.testing import assertSchemaEqual

from fmi_lakehouse.transforms.gold import baselines, features

TRAIN_START = date(2020, 1, 1)
TEST_START = features.VALIDATION_END + timedelta(days=1)


def feature_rows(
    spark: SparkSession,
    station: int,
    tmax: list[float],
    *,
    start: date,
    split: str,
    next_offset: float = 0.0,
    precip: float | None = 1.0,
) -> DataFrame:
    """Feature rows on consecutive days; the target is the next value of tmax + next_offset."""
    names = features.FEATURES_SCHEMA.fieldNames()
    rows = []
    for i, t in enumerate(tmax[:-1]):
        d = start + timedelta(days=i)
        angle = 2 * math.pi * (d.timetuple().tm_yday - 1) / 365.25
        row = dict.fromkeys(names)
        row.update(
            fmisid=station,
            date=d,
            station_name=f"station {station}",
            tmin_c=t - 5,
            tavg_c=t - 2,
            tmax_c=t,
            precip_mm=precip,
            dayofyear_sin=math.sin(angle),
            dayofyear_cos=math.cos(angle),
            tmax_next_c=tmax[i + 1] + next_offset,
            split=split,
            year=d.year,
        )
        rows.append(tuple(row[n] for n in names))
    return spark.createDataFrame(rows, features.FEATURES_SCHEMA)


def wave(n: int, seed: int, start: date = TRAIN_START) -> list[float]:
    """A seasonal cycle by calendar day from start, plus noise."""
    rng = np.random.default_rng(seed)
    doy = np.array([(start + timedelta(days=i)).timetuple().tm_yday for i in range(n)])
    seasonal = 10 - 12 * np.cos(2 * np.pi * (doy - 15) / 365.25)
    return [float(x) for x in seasonal + rng.normal(0, 2, n)]


def by_station(df: DataFrame) -> dict[int, object]:
    return {r.fmisid: r for r in df.collect()}


def test_scores_both_baselines_on_the_test_split(spark: SparkSession) -> None:
    train = feature_rows(spark, 1, wave(800, 1), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(200, 2, TEST_START), start=TEST_START, split="test")
    r = by_station(baselines.baselines_frame(train.unionByName(test)))[1]
    assert (r.train_days, r.test_days, r.uses_precip) == (799, 199, True)

    # Persistence, computed directly on the test rows.
    t = np.array(wave(200, 2, TEST_START))
    assert r.rmse_persistence_c == round(float(np.sqrt(np.mean((t[1:] - t[:-1]) ** 2))), 3)
    assert r.skill == round(1 - r.rmse_linear_c / r.rmse_persistence_c, 3)


def test_linear_fits_on_train_only(spark: SparkSession) -> None:
    # The target is exactly tmax + 3 in training, so the fitted model predicts tmax + 3.
    # In testing the target is the real next day's tmax: the error is then that of
    # "tomorrow = today + 3". A model fitted on the test rows would do much better.
    train = feature_rows(spark, 1, wave(800, 3), start=TRAIN_START, split="train")
    train_pd = pd.DataFrame(train.collect(), columns=train.columns)
    exact = train_pd.assign(tmax_next_c=train_pd.tmax_c + 3)
    test = feature_rows(spark, 1, wave(200, 4, TEST_START), start=TEST_START, split="test")
    test_pd = pd.DataFrame(test.collect(), columns=test.columns)
    r = baselines.score_station(pd.concat([exact, test_pd])).iloc[0]
    expected = np.sqrt(np.mean((test_pd.tmax_c + 3 - test_pd.tmax_next_c) ** 2))
    assert abs(r.rmse_linear_c - expected) < 1e-3


def test_perfect_persistence_gives_no_skill(spark: SparkSession) -> None:
    train = feature_rows(spark, 1, wave(800, 17), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, [5.0] * 200, start=TEST_START, split="test")
    rows = pd.DataFrame(train.unionByName(test).collect(), columns=train.columns)
    r = baselines.score_station(rows).iloc[0]
    assert r.rmse_persistence_c == 0.0 and math.isnan(r.skill)


def test_stations_are_fitted_separately(spark: SparkSession) -> None:
    a = feature_rows(spark, 1, wave(800, 5), start=TRAIN_START, split="train")
    b = feature_rows(spark, 2, wave(800, 6), start=TRAIN_START, split="train", next_offset=50)
    ta = feature_rows(spark, 1, wave(200, 7, TEST_START), start=TEST_START, split="test")
    tb = feature_rows(
        spark, 2, wave(200, 8, TEST_START), start=TEST_START, split="test", next_offset=50
    )
    rows = by_station(baselines.baselines_frame(a.unionByName(b).unionByName(ta).unionByName(tb)))
    # Station 2's targets are 50 °C higher: a pooled fit would be far off for both.
    assert rows[1].rmse_linear_c < 5 and rows[2].rmse_linear_c < 5


def test_precipitation_only_where_reported(spark: SparkSession) -> None:
    gauge = feature_rows(spark, 1, wave(800, 9), start=TRAIN_START, split="train")
    none = feature_rows(spark, 2, wave(800, 10), start=TRAIN_START, split="train", precip=None)
    tg = feature_rows(spark, 1, wave(200, 11, TEST_START), start=TEST_START, split="test")
    tn = feature_rows(
        spark, 2, wave(200, 12, TEST_START), start=TEST_START, split="test", precip=None
    )
    rows = by_station(
        baselines.baselines_frame(gauge.unionByName(none).unionByName(tg).unionByName(tn))
    )
    assert (rows[1].uses_precip, rows[2].uses_precip) == (True, False)
    assert rows[2].test_days == 199  # rows without precipitation are kept when unused


def test_too_little_data_is_not_scored(spark: SparkSession) -> None:
    short = feature_rows(spark, 1, wave(100, 13), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(200, 14, TEST_START), start=TEST_START, split="test")
    assert baselines.baselines_frame(short.unionByName(test)).count() == 0


def test_build_writes_the_table(spark: SparkSession, tmp_path: Path) -> None:
    source, target = str(tmp_path / "features"), str(tmp_path / "baselines")
    train = feature_rows(spark, 1, wave(800, 15), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(200, 16, TEST_START), start=TEST_START, split="test")
    train.unionByName(test).write.format("delta").save(source)
    metrics = baselines.build(spark, source, target)
    assert metrics["stations"] == 1
    table = baselines.read_table(spark, target)
    assertSchemaEqual(table.schema, baselines.BASELINES_SCHEMA, ignoreNullable=False)
