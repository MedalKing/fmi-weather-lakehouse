from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from fmi_lakehouse.transforms import quality, silver

STATION = 100971
START = datetime(2025, 6, 1)
SCHEMA = StructType([silver.SILVER_SCHEMA[c] for c in [*silver.BASE_COLUMNS, "year", "month"]])


def hours(
    spark: SparkSession, values: list[dict], *, start: datetime = START, at: list[int] | None = None
) -> DataFrame:
    """One silver base row per dict, at consecutive hours from start (or at the given hours)."""
    offsets = at if at is not None else list(range(len(values)))
    rows = []
    for offset, measures in zip(offsets, values, strict=True):
        ts = start + timedelta(hours=offset)
        row = dict.fromkeys(SCHEMA.fieldNames())
        row.update(fmisid=STATION, ts_utc=ts, in_station_list=True, year=ts.year, month=ts.month)
        row.update(measures)
        rows.append(tuple(row[c] for c in SCHEMA.fieldNames()))
    return spark.createDataFrame(rows, SCHEMA)


def flags_by_hour(df: DataFrame) -> dict[int, list[str]]:
    return {r.ts_utc.hour: sorted(r.qc_flags) for r in df.collect()}


def test_range_flags(spark: SparkSession) -> None:
    df = quality.add_flags(
        hours(
            spark,
            [
                {"air_temp_avg_c": 45.0},
                {"rel_humidity_avg_pct": 101.0, "precip_mm": -0.1},
                {"precip_intensity_max_mmh": 300.0, "pressure_avg_hpa": 1013.2},  # valid
                {"present_weather_code": 100, "wind_speed_max_ms": 41.0},
            ],
        )
    )
    assert flags_by_hour(df) == {
        0: ["range:air_temp_avg_c"],
        1: ["range:precip_mm", "range:rel_humidity_avg_pct"],
        2: [],
        3: ["range:present_weather_code", "range:wind_speed_max_ms"],
    }


def test_consistency_flags(spark: SparkSession) -> None:
    df = quality.add_flags(
        hours(
            spark,
            [
                {"air_temp_min_c": 5.0, "air_temp_avg_c": 4.0, "air_temp_max_c": 6.0},
                {"wind_speed_min_ms": 1.0, "wind_speed_avg_ms": 3.0, "wind_speed_max_ms": 2.0},
                {"air_temp_min_c": 4.0, "air_temp_avg_c": 4.0, "air_temp_max_c": 4.0},  # ok
                {"air_temp_avg_c": 4.0},  # min and max missing: not checked
            ],
        )
    )
    assert flags_by_hour(df) == {
        0: ["consistency:air_temp"],
        1: ["consistency:wind_speed"],
        2: [],
        3: [],
    }


def test_gap(spark: SparkSession) -> None:
    df = quality.add_flags(hours(spark, [{}, {}, {}], at=[0, 1, 4]))
    rows = {r.ts_utc.hour: (r.hours_since_previous, r.qc_flags) for r in df.collect()}
    assert rows == {0: (None, []), 1: (1, []), 4: (3, ["gap"])}


def test_stuck_temperature(spark: SparkSession) -> None:
    six = [{"air_temp_avg_c": 5.0}] * 6 + [{"air_temp_avg_c": 5.1}]
    df = quality.add_flags(hours(spark, six))
    flagged = {h for h, f in flags_by_hour(df).items() if "stuck:air_temp_avg_c" in f}
    assert flagged == {0, 1, 2, 3, 4, 5}

    five = [{"air_temp_avg_c": 5.0}] * 5 + [{"air_temp_avg_c": 5.1}]
    assert all(f == [] for f in flags_by_hour(quality.add_flags(hours(spark, five))).values())


def test_missing_hour_breaks_a_stuck_run(spark: SparkSession) -> None:
    df = quality.add_flags(hours(spark, [{"air_temp_avg_c": 5.0}] * 6, at=[0, 1, 2, 4, 5, 6]))
    assert not any("stuck:air_temp_avg_c" in f for f in flags_by_hour(df).values())


def test_exempt_values_are_not_stuck(spark: SparkSession) -> None:
    calm_fog = [{"wind_speed_avg_ms": 0.0, "rel_humidity_avg_pct": 100.0}] * 24
    calm_fog += [{"wind_speed_avg_ms": 0.0, "rel_humidity_avg_pct": 96.0}] * 24
    assert all(f == [] for f in flags_by_hour(quality.add_flags(hours(spark, calm_fog))).values())

    humid = [{"rel_humidity_avg_pct": 80.0}] * 12
    flags = flags_by_hour(quality.add_flags(hours(spark, humid)))
    assert all(f == ["stuck:rel_humidity_avg_pct"] for f in flags.values())


def test_context_is_used_but_not_returned(spark: SparkSession) -> None:
    # Three hours at the end of May and three at the start of June: a run of six.
    may = hours(spark, [{"air_temp_avg_c": 5.0}] * 3, start=START - timedelta(hours=3))
    june = hours(spark, [{"air_temp_avg_c": 5.0}] * 3)
    df = quality.add_flags(june, context=may)
    rows = df.collect()
    assert sorted(r.ts_utc for r in rows) == [START + timedelta(hours=h) for h in range(3)]
    assert all(r.qc_flags == ["stuck:air_temp_avg_c"] for r in rows)
    assert {r.hours_since_previous for r in rows} == {1}


def test_flag_counts(spark: SparkSession) -> None:
    df = quality.add_flags(
        hours(spark, [{"air_temp_avg_c": 45.0}, {"air_temp_avg_c": 46.0}, {}], at=[0, 1, 5])
    )
    counts = {r.flag: r["count"] for r in quality.flag_counts(df).collect()}
    assert counts == {"rows": 3, "range:air_temp_avg_c": 2, "gap": 1}
