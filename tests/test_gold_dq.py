from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertSchemaEqual

from fmi_lakehouse.transforms import quality, silver
from fmi_lakehouse.transforms.gold import dq

STATION = 100971


def silver_rows(
    spark: SparkSession, rows: list[tuple[datetime, dict]], station: int = STATION
) -> DataFrame:
    names = silver.SILVER_SCHEMA.fieldNames()
    out = []
    for ts, values in rows:
        values = dict(values)
        row = dict.fromkeys(names)
        row.update(
            fmisid=station,
            ts_utc=ts,
            station_name=f"station {station}",
            region="Helsinki",
            in_station_list=True,
            qc_flags=values.pop("flags", []),
            row_hash=0,
            updated_at=ts,
            year=ts.year,
            month=ts.month,
        )
        row.update(values)
        out.append(tuple(row[n] for n in names))
    return spark.createDataFrame(out, silver.SILVER_SCHEMA)


def by_month(df: DataFrame) -> dict[tuple[int, int, int], object]:
    rows = df.collect()
    out = {(r.fmisid, r.year, r.month): r for r in rows}
    assert len(out) == len(rows)
    return out


def test_counts_and_flags(spark: SparkSession) -> None:
    start = datetime(2024, 2, 1, tzinfo=UTC)
    rows = [
        (start + timedelta(hours=h), {"air_temp_avg_c": 1.0, "precip_mm": 0.0}) for h in range(4)
    ]
    rows[1][1]["flags"] = ["range:air_temp_avg_c", "gap"]
    rows[2][1]["flags"] = ["gap"]
    rows[3][1]["precip_mm"] = None
    r = by_month(dq.dq_frame(silver_rows(spark, rows)))[(STATION, 2024, 2)]
    assert (r.hours_expected, r.hours_present, r.temp_hours, r.precip_hours) == (696, 4, 4, 3)
    assert (r.hours_flagged, r.flagged_pct) == (2, 50.0)
    assert r.coverage_pct == round(100 * 4 / 696, 1)
    assert (r.gap, r.range_air_temp_avg_c, r.stuck_air_temp_avg_c) == (2, 1, 0)
    assert (r.station_name, r.region, r.in_station_list) == (f"station {STATION}", "Helsinki", True)


def test_silent_months_get_a_row(spark: SparkSession) -> None:
    rows = [(datetime(2024, 11, 30, 23, tzinfo=UTC), {}), (datetime(2025, 2, 1, tzinfo=UTC), {})]
    months = by_month(dq.dq_frame(silver_rows(spark, rows)))
    assert sorted(months) == [
        (STATION, 2024, 11),
        (STATION, 2024, 12),
        (STATION, 2025, 1),
        (STATION, 2025, 2),
    ]
    silent = months[(STATION, 2025, 1)]
    assert (silent.hours_present, silent.coverage_pct, silent.flagged_pct) == (0, 0.0, None)
    assert silent.hours_expected == 31 * 24
    assert (silent.temp_hours, silent.precip_hours, silent.hours_flagged, silent.gap) == (
        0,
        0,
        0,
        0,
    )
    assert months[(STATION, 2024, 11)].hours_expected == 30 * 24
    assert months[(STATION, 2025, 2)].hours_expected == 28 * 24
    assert silent.station_name == f"station {STATION}"


def test_stations_have_their_own_month_ranges(spark: SparkSession) -> None:
    a = silver_rows(
        spark,
        [(datetime(2025, 1, 5, tzinfo=UTC), {}), (datetime(2025, 3, 5, tzinfo=UTC), {})],
        station=1,
    )
    b = silver_rows(spark, [(datetime(2025, 3, 5, tzinfo=UTC), {})], station=2)
    months = by_month(dq.dq_frame(a.unionByName(b)))
    assert sorted(months) == [(1, 2025, 1), (1, 2025, 2), (1, 2025, 3), (2, 2025, 3)]


def test_all_flags_has_every_flag_add_flags_produces(spark: SparkSession) -> None:
    # One hour outside every range and inconsistent, then a gap and a stuck run.
    # Above the upper limit, or below the lower one where there is no upper limit.
    bad = {
        c: high + 1000.0 if high is not None else low - 1.0
        for c, (low, high) in quality.RANGES.items()
    }
    bad["present_weather_code"] = 1000
    # Minimums above the means: inconsistent as well as out of range.
    bad.update(air_temp_min_c=2000.0, wind_speed_min_ms=2000.0)
    hours = [(datetime(2025, 6, 1, tzinfo=UTC), bad)]
    stuck = {c: 5.0 for c in quality.STUCK_HOURS}
    hours += [
        (datetime(2025, 6, 1, 3, tzinfo=UTC) + timedelta(hours=h), dict(stuck)) for h in range(12)
    ]
    rows = silver_rows(spark, hours).select(*silver.BASE_COLUMNS, "year", "month")
    produced = {f for r in quality.add_flags(rows).collect() for f in r.qc_flags}
    assert produced == set(quality.ALL_FLAGS)
    assert {
        "gap",
        "consistency:air_temp",
        "consistency:wind_speed",
        "stuck:air_temp_avg_c",
    } <= produced
    assert len(set(quality.ALL_FLAGS)) == len(quality.ALL_FLAGS)
    names = dq.DQ_SCHEMA.fieldNames()
    assert len(set(names)) == len(names)  # no flag column collides with another column


def test_build_writes_the_table(spark: SparkSession, tmp_path: Path) -> None:
    source, target = str(tmp_path / "silver"), str(tmp_path / "dq")
    silver_rows(
        spark, [(datetime(2025, 1, 5, tzinfo=UTC), {}), (datetime(2025, 3, 5, tzinfo=UTC), {})]
    ).write.format("delta").save(source)
    assert dq.build(spark, source, target) == 3
    assert dq.build(spark, source, target) == 3  # a rebuild replaces, not appends
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{target}`").first()
    assert detail.partitionColumns == ["year"]
    assertSchemaEqual(dq.read_table(spark, target).schema, dq.DQ_SCHEMA, ignoreNullable=False)


def test_the_latest_station_attributes_are_used(spark: SparkSession) -> None:
    # Renamed between two monthly silver loads: still one row per month, with the new name.
    old = silver_rows(spark, [(datetime(2025, 1, 5, tzinfo=UTC), {})]).withColumn(
        "station_name", F.lit("Old name")
    )
    new = silver_rows(spark, [(datetime(2025, 2, 5, tzinfo=UTC), {})])
    rows = dq.dq_frame(old.unionByName(new)).collect()
    assert sorted((r.month, r.station_name) for r in rows) == [
        (1, f"station {STATION}"),
        (2, f"station {STATION}"),
    ]
