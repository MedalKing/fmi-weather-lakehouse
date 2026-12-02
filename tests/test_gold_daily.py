from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.testing import assertSchemaEqual

from fmi_lakehouse.transforms import silver
from fmi_lakehouse.transforms.gold import daily

STATION = 100971
# 2025-06-01 00:00 in Helsinki (UTC+3 in summer) is 2025-05-31 21:00 UTC.
JUNE_1 = datetime(2025, 5, 31, 21)


def silver_rows(spark: SparkSession, rows: list[tuple[datetime, dict]]) -> DataFrame:
    """Silver rows for one station: (ts_utc, column values), qc_flags given as "flags"."""
    names = silver.SILVER_SCHEMA.fieldNames()
    out = []
    for ts, values in rows:
        row = dict.fromkeys(names)
        row.update(
            fmisid=STATION,
            ts_utc=ts,
            station_name="Helsinki Kaisaniemi",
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


def hours_from(start: datetime, n: int, values: dict) -> list[tuple[datetime, dict]]:
    return [(start + timedelta(hours=h), dict(values)) for h in range(n)]


def by_date(df: DataFrame) -> dict[date, object]:
    rows = df.collect()
    out = {r.date: r for r in rows}
    assert len(out) == len(rows)
    return out


def test_aggregates_over_a_local_day(spark: SparkSession) -> None:
    temps = [(10.0, 12.0, 8.0, 0.0), (11.0, 14.0, 9.0, 0.4), (12.0, 13.0, 7.5, 1.1)]
    rows = [
        (
            JUNE_1 + timedelta(hours=h),
            {"air_temp_avg_c": a, "air_temp_max_c": hi, "air_temp_min_c": lo, "precip_mm": p},
        )
        for h, (a, hi, lo, p) in enumerate(temps)
    ]
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    assert (day.tmax_c, day.tmin_c, day.tavg_c, day.precip_mm) == (14.0, 7.5, 11.0, 1.5)
    assert (day.hours_expected, day.hours_present, day.temp_hours, day.precip_hours) == (
        24,
        3,
        3,
        3,
    )
    assert (day.coverage_pct, day.temp_coverage_pct) == (12.5, 12.5)
    assert (day.station_name, day.in_station_list, day.year) == ("Helsinki Kaisaniemi", True, 2025)


def test_day_boundary_is_local_midnight(spark: SparkSession) -> None:
    rows = [
        (JUNE_1 - timedelta(hours=1), {"air_temp_avg_c": 1.0}),  # 23:00 on 31 May, local
        (JUNE_1, {"air_temp_avg_c": 2.0}),  # 00:00 on 1 June, local
    ]
    days = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))
    assert {d: r.tavg_c for d, r in days.items()} == {date(2025, 5, 31): 1.0, date(2025, 6, 1): 2.0}


def test_day_boundary_ignores_the_session_time_zone(spark: SparkSession) -> None:
    hourly = silver_rows(spark, [(JUNE_1 - timedelta(hours=1), {}), (JUNE_1, {})])
    original = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
    try:
        df = daily.daily_frame(spark, hourly)
        assert sorted(by_date(df)) == [date(2025, 5, 31), date(2025, 6, 1)]
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)


@pytest.mark.parametrize(
    ("local_day", "utc_start", "hours"),
    [
        (date(2025, 3, 30), datetime(2025, 3, 29, 22), 23),  # clocks go forward
        (date(2025, 10, 26), datetime(2025, 10, 25, 21), 25),  # clocks go back
        (date(2025, 1, 15), datetime(2025, 1, 14, 22), 24),
    ],
)
def test_full_days_have_full_coverage_across_dst(
    spark: SparkSession, local_day: date, utc_start: datetime, hours: int
) -> None:
    rows = hours_from(utc_start, hours, {"air_temp_avg_c": 1.0})
    days = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))
    assert list(days) == [local_day]
    day = days[local_day]
    assert (day.hours_expected, day.hours_present, day.coverage_pct) == (hours, hours, 100.0)


def test_day_lengths(spark: SparkSession) -> None:
    lengths = {
        r.date: r.hours_expected
        for r in daily.day_lengths(spark, date(2025, 1, 1), date(2025, 12, 31)).collect()
    }
    assert len(lengths) == 365
    assert lengths[date(2025, 3, 30)] == 23
    assert lengths[date(2025, 10, 26)] == 25
    assert sum(lengths.values()) == 365 * 24


def test_flagged_values_are_left_out(spark: SparkSession) -> None:
    rows = [
        (
            JUNE_1,
            {"air_temp_avg_c": 10.0, "air_temp_max_c": 83.1, "flags": ["range:air_temp_max_c"]},
        ),
        (
            JUNE_1 + timedelta(hours=1),
            {
                "air_temp_avg_c": 30.0,
                "air_temp_min_c": 31.0,
                "air_temp_max_c": 32.0,
                "flags": ["consistency:air_temp"],
            },
        ),
        # Stuck values are suspect, not errors: they are used.
        (
            JUNE_1 + timedelta(hours=2),
            {"air_temp_avg_c": 12.0, "air_temp_max_c": 13.0, "flags": ["stuck:air_temp_avg_c"]},
        ),
    ]
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    # The first hour's average is valid on its own, but the hour has a temperature fault.
    assert (day.tmax_c, day.tmin_c, day.tavg_c) == (13.0, None, 12.0)
    assert (day.hours_present, day.temp_hours) == (3, 1)


def test_a_fault_in_one_temperature_drops_the_hour(spark: SparkSession) -> None:
    # As in the data: an impossible minimum paired with a maximum just inside the range.
    rows = [
        (
            JUNE_1,
            {
                "air_temp_min_c": -60.1,
                "air_temp_avg_c": 8.0,
                "air_temp_max_c": 40.0,
                "flags": ["range:air_temp_min_c"],
            },
        ),
        (
            JUNE_1 + timedelta(hours=1),
            {"air_temp_min_c": 7.0, "air_temp_avg_c": 8.0, "air_temp_max_c": 9.0},
        ),
    ]
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    assert (day.tmin_c, day.tavg_c, day.tmax_c, day.temp_hours) == (7.0, 8.0, 9.0, 1)


def test_sums_are_rounded(spark: SparkSession) -> None:
    rows = hours_from(JUNE_1, 3, {"precip_mm": 0.1, "air_temp_avg_c": 1.0 / 3})
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    assert (day.precip_mm, day.tavg_c) == (0.3, 0.33)


def test_precipitation_codes(spark: SparkSession) -> None:
    rows = [
        # FMI's "no precipitation" code; silver flags it as out of range. Thesis rule: 0.0.
        (JUNE_1, {"precip_mm": -1.0, "flags": ["range:precip_mm"]}),
        (JUNE_1 + timedelta(hours=1), {"precip_mm": 0.0}),
        (JUNE_1 + timedelta(hours=2), {"precip_mm": 0.3}),
        (JUNE_1 + timedelta(hours=3), {"precip_mm": 250.0, "flags": ["range:precip_mm"]}),
        (JUNE_1 + timedelta(hours=4), {"precip_mm": None}),
    ]
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    assert (day.precip_mm, day.precip_hours) == (0.3, 3)


def test_no_precipitation_sensor_gives_null(spark: SparkSession) -> None:
    rows = hours_from(JUNE_1, 3, {"air_temp_avg_c": 5.0, "precip_mm": None})
    day = by_date(daily.daily_frame(spark, silver_rows(spark, rows)))[date(2025, 6, 1)]
    assert (day.precip_mm, day.precip_hours) == (None, 0)


def test_build_writes_a_partitioned_table(spark: SparkSession, tmp_path: Path) -> None:
    source, target = str(tmp_path / "silver"), str(tmp_path / "gold_daily")
    rows = hours_from(JUNE_1 - timedelta(hours=2), 4, {"air_temp_avg_c": 5.0})
    silver_rows(spark, rows).write.format("delta").save(source)
    assert daily.build(spark, source, target) == 2
    assert daily.build(spark, source, target) == 2  # a rebuild replaces, not appends
    table = daily.read_table(spark, target)
    assertSchemaEqual(table.schema, daily.DAILY_SCHEMA, ignoreNullable=True)
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{target}`").first()
    assert detail.partitionColumns == ["year"]
