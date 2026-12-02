"""Gold baselines: next-day tmax per station, persistence and linear regression.

"The thesis baseline at scale": for every station in gold_features, two baselines are
scored on the test split (2024-06-30 to 2025-12-30), each station on its own:
- persistence: tomorrow's tmax is today's tmax;
- linear regression (ordinary least squares) on the thesis inputs (tmin, tavg, tmax, day
  of year as sine and cosine), fitted on the training split only (up to 2022-12-30).
  Precipitation is added for stations that report it on at least PRECIP_MIN_SHARE of
  their training days; their rows without precipitation are then left out of both
  baselines, so the two are scored on the same days.

The validation split is not used: neither baseline has anything to tune. A station
needs MIN_TRAIN_DAYS training days and MIN_TEST_DAYS test days to be scored.

The inputs are gold_features', known at 18:00 UTC (see that module), not the thesis's
FMI daily values, so the linear RMSE is not the thesis's: for Espoo Nuuksio it is about
2.45 °C here against 2.31 °C in the thesis, whose tavg and precipitation overlapped the
target's window. Persistence uses only tmax, which matches FMI's, and agrees with the
thesis (2.65 °C against 2.64 °C).

Caveats: a station that reports precipitation in training but loses its gauge later is
scored only on its test days with precipitation (or not at all, below MIN_TEST_DAYS);
and a station with only part of a year of test days is scored on those seasons, so its
RMSE is less comparable with full-year stations.

With ``--mlflow-experiment`` (the Databricks job passes one), each build is also logged
as an MLflow run: summary metrics, the settings, and the per-station table as a CSV.

    python -m fmi_lakehouse.transforms.gold.baselines --features data/delta/gold_features \\
        --target data/delta/gold_baselines \\
        [--mlflow-experiment /Users/<you>/fmi-weather-lakehouse-baselines]
"""

from __future__ import annotations

import argparse
import math
import tempfile
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from fmi_lakehouse.transforms.gold import features, read_table, write_table

THESIS_INPUTS = ["tmin_c", "tavg_c", "tmax_c", "dayofyear_sin", "dayofyear_cos"]
PRECIP = "precip_mm"
TARGET = "tmax_next_c"
PRECIP_MIN_SHARE = 0.95
MIN_TRAIN_DAYS = 365
MIN_TEST_DAYS = 90

BASELINES_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("station_name", StringType()),
        StructField("region", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("uses_precip", BooleanType(), nullable=False),
        StructField("train_days", IntegerType(), nullable=False),
        StructField("test_days", IntegerType(), nullable=False),
        StructField("rmse_persistence_c", DoubleType(), nullable=False),
        StructField("rmse_linear_c", DoubleType(), nullable=False),
        # 1 - rmse_linear / rmse_persistence: the share of persistence's error removed.
        # Null only if persistence is perfect (RMSE 0), e.g. a sensor stuck all test long.
        StructField("skill", DoubleType()),
    ]
)
_INPUT_COLUMNS = [
    "fmisid",
    "station_name",
    "region",
    "latitude",
    "longitude",
    *THESIS_INPUTS,
    PRECIP,
    TARGET,
    "split",
]


# A typed empty result, for stations that aren't scored.
_EMPTY = pd.DataFrame(
    {
        "fmisid": pd.Series(dtype="int32"),
        "station_name": pd.Series(dtype="object"),
        "region": pd.Series(dtype="object"),
        "latitude": pd.Series(dtype="float64"),
        "longitude": pd.Series(dtype="float64"),
        "uses_precip": pd.Series(dtype="bool"),
        "train_days": pd.Series(dtype="int32"),
        "test_days": pd.Series(dtype="int32"),
        "rmse_persistence_c": pd.Series(dtype="float64"),
        "rmse_linear_c": pd.Series(dtype="float64"),
        "skill": pd.Series(dtype="float64"),
    }
)


def _rmse(error: np.ndarray) -> float:
    return float(np.sqrt(np.mean(error**2)))


def score_station(rows: pd.DataFrame) -> pd.DataFrame:
    """One station's rows (gold_features columns) -> its baseline row, or none."""
    train, test = rows[rows.split == "train"], rows[rows.split == "test"]
    uses_precip = len(train) > 0 and train[PRECIP].notna().mean() >= PRECIP_MIN_SHARE
    inputs = [*THESIS_INPUTS, PRECIP] if uses_precip else THESIS_INPUTS
    train = train.dropna(subset=[*inputs, TARGET])
    test = test.dropna(subset=[*inputs, TARGET])
    if len(train) < MIN_TRAIN_DAYS or len(test) < MIN_TEST_DAYS:
        return _EMPTY.copy()

    def design(d: pd.DataFrame) -> np.ndarray:
        return np.c_[np.ones(len(d)), d[inputs].to_numpy(dtype=float)]

    beta, *_ = np.linalg.lstsq(design(train), train[TARGET].to_numpy(dtype=float), rcond=None)
    target = test[TARGET].to_numpy(dtype=float)
    rmse_linear = _rmse(design(test) @ beta - target)
    rmse_persistence = _rmse(test["tmax_c"].to_numpy(dtype=float) - target)
    first = rows.iloc[0]
    return pd.DataFrame(
        [
            {
                "fmisid": int(first.fmisid),
                "station_name": first.station_name,
                "region": first.region,
                "latitude": first.latitude,
                "longitude": first.longitude,
                "uses_precip": bool(uses_precip),
                "train_days": len(train),
                "test_days": len(test),
                "rmse_persistence_c": round(rmse_persistence, 3),
                "rmse_linear_c": round(rmse_linear, 3),
                "skill": round(1 - rmse_linear / rmse_persistence, 3)
                if rmse_persistence > 0
                else None,
            }
        ]
    )


def baselines_frame(feature_rows: DataFrame) -> DataFrame:
    """Per-station baselines, fitted and scored station by station with applyInPandas."""
    rows = feature_rows.where(F.col("split").isin("train", "test")).select(*_INPUT_COLUMNS)
    return rows.groupBy("fmisid").applyInPandas(score_station, BASELINES_SCHEMA)


def summary(table: pd.DataFrame, nuuksio: int = 852678) -> dict[str, float]:
    """Headline metrics over all scored stations, plus Espoo Nuuksio (the thesis station)."""
    metrics = {
        "stations": float(len(table)),
        "median_rmse_persistence_c": float(table.rmse_persistence_c.median()),
        "median_rmse_linear_c": float(table.rmse_linear_c.median()),
        "median_skill": float(table.skill.median()),
        # Compared on the RMSEs, not the rounded skill.
        "stations_linear_better": float((table.rmse_linear_c < table.rmse_persistence_c).sum()),
    }
    row = table[table.fmisid == nuuksio]
    if len(row):
        metrics["nuuksio_rmse_persistence_c"] = float(row.rmse_persistence_c.iloc[0])
        metrics["nuuksio_rmse_linear_c"] = float(row.rmse_linear_c.iloc[0])
    return metrics


def log_to_mlflow(table: pd.DataFrame, experiment: str | None) -> str | None:
    """Log the build as a run in experiment; nothing without one. Returns the run id.

    Only with an experiment: a job task has no default experiment, and locally a run
    would land in a stray ./mlruns directory.
    """
    if not experiment:
        return None
    try:
        import mlflow
    except ImportError:
        print(f"MLflow not installed: run not logged to {experiment}", flush=True)
        return None
    mlflow.set_experiment(experiment)
    with mlflow.start_run(run_name="per-station baselines") as run:
        mlflow.log_params(
            {
                "inputs": ",".join(THESIS_INPUTS),
                "precip_min_share": PRECIP_MIN_SHARE,
                "train_end": str(features.TRAIN_END),
                "test_start": str(features.VALIDATION_END + timedelta(days=1)),
                "min_train_days": MIN_TRAIN_DAYS,
                "min_test_days": MIN_TEST_DAYS,
            }
        )
        # MLflow rejects NaN metrics, e.g. medians of an empty table.
        metrics = {k: v for k, v in summary(table).items() if math.isfinite(v)}
        mlflow.log_metrics(metrics)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "baselines_per_station.csv"
            table.sort_values("fmisid").to_csv(path, index=False)
            mlflow.log_artifact(str(path))
        return run.info.run_id


def build(
    spark: SparkSession, features_table: str, target: str, experiment: str | None = None
) -> dict[str, float]:
    """Rebuild the baselines table; log to MLflow if available. Returns the summary."""
    write_table(baselines_frame(read_table(spark, features_table)), target, BASELINES_SCHEMA, [])
    table = read_table(spark, target).toPandas()
    log_to_mlflow(table, experiment)
    return summary(table)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--features", default="data/delta/gold_features", help="Delta path or table"
    )
    parser.add_argument("--target", default="data/delta/gold_baselines", help="Delta path or table")
    parser.add_argument("--mlflow-experiment", help="MLflow experiment path (optional)")
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-gold-baselines")
    for name, value in build(spark, args.features, args.target, args.mlflow_experiment).items():
        print(f"{name}: {value:.3f}" if value % 1 else f"{name}: {int(value)}", flush=True)


if __name__ == "__main__":
    main()
