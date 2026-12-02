import math
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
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
    assert r.skill == pytest.approx(1 - r.rmse_linear_c / r.rmse_persistence_c, abs=0.001)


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


def test_perfect_persistence_gives_null_skill(spark: SparkSession, tmp_path: Path) -> None:
    # Through Spark and the Delta write: skill is null, not NaN in a NOT NULL column.
    source, target = str(tmp_path / "features"), str(tmp_path / "baselines")
    train = feature_rows(spark, 1, wave(800, 17), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, [5.0] * 200, start=TEST_START, split="test")
    train.unionByName(test).write.format("delta").save(source)
    baselines.build(spark, source, target)
    r = baselines.read_table(spark, target).first()
    assert r.rmse_persistence_c == 0.0 and r.skill is None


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


def test_precipitation_is_an_input_where_reported(spark: SparkSession) -> None:
    # The target depends on precipitation: only a model that uses it fits well.
    def rows(station: int, start: date, split: str, n: int, seed: int) -> pd.DataFrame:
        df = feature_rows(spark, station, wave(n, seed, start), start=start, split=split)
        pdf = pd.DataFrame(df.collect(), columns=df.columns)
        rng = np.random.default_rng(seed)
        pdf["precip_mm"] = rng.uniform(0, 10, len(pdf))
        return pdf.assign(tmax_next_c=pdf.tmax_c + 2 * pdf.precip_mm)

    train, test = rows(1, TRAIN_START, "train", 800, 20), rows(1, TEST_START, "test", 200, 21)
    r = baselines.score_station(pd.concat([train, test])).iloc[0]
    assert r.uses_precip and r.rmse_linear_c < 0.01

    # Below the 95 % threshold precipitation isn't used, and every test row is kept.
    sparse = train.copy()
    sparse.loc[sparse.index[: int(len(sparse) * 0.06)], "precip_mm"] = None
    test_gaps = test.copy()
    test_gaps.loc[test_gaps.index[:10], "precip_mm"] = None
    r = baselines.score_station(pd.concat([sparse, test_gaps])).iloc[0]
    assert not r.uses_precip and r.test_days == len(test)


def test_rows_without_precipitation_are_left_out_of_both_baselines(spark: SparkSession) -> None:
    train = feature_rows(spark, 1, wave(800, 22), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(200, 23, TEST_START), start=TEST_START, split="test")
    tpd = pd.DataFrame(test.collect(), columns=test.columns)
    tpd.loc[tpd.index[:30], "precip_mm"] = None
    rows = pd.concat([pd.DataFrame(train.collect(), columns=train.columns), tpd])
    r = baselines.score_station(rows).iloc[0]
    kept = tpd.dropna(subset=["precip_mm"])
    persistence = np.sqrt(np.mean((kept.tmax_c - kept.tmax_next_c) ** 2))
    assert r.uses_precip and r.test_days == len(kept)
    assert r.rmse_persistence_c == pytest.approx(persistence, abs=0.001)


def test_validation_rows_are_not_used(spark: SparkSession) -> None:
    train = feature_rows(spark, 1, wave(800, 24), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(200, 25, TEST_START), start=TEST_START, split="test")
    noise = feature_rows(
        spark,
        1,
        wave(300, 26, date(2023, 1, 1)),
        start=date(2023, 1, 1),
        split="validation",
        next_offset=100,
    )
    plain = by_station(baselines.baselines_frame(train.unionByName(test)))[1]
    with_validation = by_station(
        baselines.baselines_frame(train.unionByName(test).unionByName(noise))
    )[1]
    assert plain == with_validation


def test_too_few_test_days_are_not_scored(spark: SparkSession) -> None:
    train = feature_rows(spark, 1, wave(800, 27), start=TRAIN_START, split="train")
    test = feature_rows(spark, 1, wave(80, 28, TEST_START), start=TEST_START, split="test")
    assert baselines.baselines_frame(train.unionByName(test)).count() == 0


def test_summary_and_mlflow_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types

    table = pd.DataFrame(
        {
            "fmisid": [852678, 2],
            "rmse_persistence_c": [2.6, 3.0],
            "rmse_linear_c": [2.4, 3.1],
            "skill": [0.077, None],
        }
    )
    m = baselines.summary(table)
    assert m["stations_linear_better"] == 1.0 and m["nuuksio_rmse_linear_c"] == 2.4

    # No experiment: nothing is logged, and mlflow isn't even imported.
    monkeypatch.setitem(sys.modules, "mlflow", None)
    assert baselines.log_to_mlflow(table, None) is None

    # With an experiment: the run is logged, without non-finite metrics.
    calls: dict[str, object] = {}

    class Run:
        info = types.SimpleNamespace(run_id="run-1")

        def __enter__(self) -> "Run":
            return self

        def __exit__(self, *exc: object) -> None:
            return None

    fake = types.SimpleNamespace(
        set_experiment=lambda name: calls.setdefault("experiment", name),
        start_run=lambda run_name: Run(),
        log_params=lambda params: calls.setdefault("params", params),
        log_metrics=lambda metrics: calls.setdefault("metrics", metrics),
        log_artifact=lambda path: calls.setdefault("artifact", Path(path).name),
    )
    monkeypatch.setitem(sys.modules, "mlflow", fake)
    empty = table.iloc[0:0]
    assert baselines.log_to_mlflow(empty, "/Users/x/exp") == "run-1"
    assert calls["experiment"] == "/Users/x/exp"
    assert calls["metrics"] == {"stations": 0.0, "stations_linear_better": 0.0}
    assert calls["artifact"] == "baselines_per_station.csv"
    assert calls["params"]["test_start"] == "2024-06-30"
