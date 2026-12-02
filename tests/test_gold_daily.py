from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertSchemaEqual

from fmi_lakehouse.transforms import silver
from fmi_lakehouse.transforms.gold import daily

STATION = 100971
D = date(2025, 6, 2)
# Time-zone aware: PySpark reads naive datetimes in the machine's local time zone.
MIDNIGHT = datetime(2025, 6, 2, tzinfo=UTC)  # 00:00 UTC on day D


def at(hours: float) -> datetime:
    """The UTC timestamp hours after 00:00 on day D (negative: before it)."""
    return MIDNIGHT + timedelta(hours=hours)


def silver_rows(
    spark: SparkSession, rows: list[tuple[datetime, dict]], station: int = STATION
) -> DataFrame:
    """Silver rows for one station: (ts_utc, column values), qc_flags given as "flags"."""
    names = silver.SILVER_SCHEMA.fieldNames()
    out = []
    for ts, values in rows:
        values = dict(values)
        row = dict.fromkeys(names)
        row.update(
            fmisid=station,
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


def by_date(df: DataFrame) -> dict[date, object]:
    rows = df.collect()
    out = {r.date: r for r in rows}
    assert len(out) == len(rows)
    return out


def days_of(spark: SparkSession, rows: list[tuple[datetime, dict]]) -> dict[date, object]:
    return by_date(daily.daily_frame(silver_rows(spark, rows)))


def day_before(d: date) -> date:
    return d - timedelta(days=1)


def test_tmax_and_tmin_window_is_18_to_18_utc(spark: SparkSession) -> None:
    rows = [
        (at(-6), {"air_temp_max_c": 1.0, "air_temp_min_c": 1.0}),  # 18:00 on D-1: day D-1
        (at(-5), {"air_temp_max_c": 2.0, "air_temp_min_c": 2.0}),  # 19:00 on D-1: day D
        (at(18), {"air_temp_max_c": 3.0, "air_temp_min_c": 3.0}),  # 18:00 on D: day D
        (at(19), {"air_temp_max_c": 4.0, "air_temp_min_c": 4.0}),  # 19:00 on D: day D+1
        (at(20), {"air_temp_max_c": 5.0}),  # no minimum: not counted in minmax_hours
    ]
    days = days_of(spark, rows)
    # Each row also falls in the other values' windows, which can add days without tmax.
    assert {d: (r.tmax_c, r.tmin_c, r.minmax_hours) for d, r in days.items() if r.minmax_hours} == {
        day_before(D): (1.0, 1.0, 1),
        D: (3.0, 2.0, 2),
        D + timedelta(days=1): (5.0, 4.0, 1),
    }


def test_tavg_window_is_22_to_22_utc(spark: SparkSession) -> None:
    rows = [
        (at(-2), {"air_temp_avg_c": 1.0}),  # 22:00 on D-1: day D-1
        (at(-1), {"air_temp_avg_c": 2.0}),  # 23:00 on D-1: day D
        (at(22), {"air_temp_avg_c": 4.0}),  # 22:00 on D: day D
        (at(23), {"air_temp_avg_c": 7.0}),  # 23:00 on D: day D+1
    ]
    days = days_of(spark, rows)
    assert {
        d: (r.tavg_c, r.tavg_hours, r.hours_present) for d, r in days.items() if r.tavg_hours
    } == {
        day_before(D): (1.0, 1, 1),
        D: (3.0, 2, 2),
        D + timedelta(days=1): (7.0, 1, 1),
    }


def test_precip_window_is_06_to_06_utc(spark: SparkSession) -> None:
    rows = [
        (at(6), {"precip_mm": 1.0}),  # 06:00 on D: day D-1
        (at(7), {"precip_mm": 2.0}),  # 07:00 on D: day D
        (at(30), {"precip_mm": 3.0}),  # 06:00 on D+1: day D
        (at(31), {"precip_mm": 7.0}),  # 07:00 on D+1: day D+1
    ]
    days = days_of(spark, rows)
    assert {d: (r.precip_mm, r.precip_hours) for d, r in days.items() if r.precip_hours} == {
        day_before(D): (1.0, 1),
        D: (5.0, 2),
        D + timedelta(days=1): (7.0, 1),
    }


def test_a_full_day(spark: SparkSession) -> None:
    # 24 hours from 23:00 on D-1 to 22:00 on D: the whole tavg window of day D.
    temps = [10.0 + h % 5 for h in range(24)]
    rows = [
        (at(h - 1), {"air_temp_avg_c": t, "air_temp_max_c": t + 1, "air_temp_min_c": t - 1})
        for h, t in enumerate(temps)
    ]
    day = days_of(spark, rows)[D]
    assert (day.tavg_c, day.tavg_hours, day.hours_present, day.coverage_pct) == (
        round(sum(temps) / 24, 2),
        24,
        24,
        100.0,
    )
    assert (day.station_name, day.in_station_list, day.year) == ("Helsinki Kaisaniemi", True, 2025)


def test_windows_ignore_the_session_time_zone(spark: SparkSession) -> None:
    hourly = silver_rows(
        spark,
        [
            (at(-6), {"air_temp_max_c": 1.0, "air_temp_min_c": 1.0}),
            (at(-5), {"air_temp_max_c": 2.0, "air_temp_min_c": 2.0}),
        ],
    )
    original = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
    try:
        days = by_date(daily.daily_frame(hourly))
    finally:
        spark.conf.set("spark.sql.session.timeZone", original)
    assert {d: r.tmax_c for d, r in days.items() if r.minmax_hours} == {day_before(D): 1.0, D: 2.0}


def test_a_range_fault_drops_the_hours_temperatures(spark: SparkSession) -> None:
    # As in the data: an impossible minimum paired with a maximum just inside the range.
    rows = [
        (
            at(1),
            {
                "air_temp_min_c": -60.1,
                "air_temp_avg_c": 8.0,
                "air_temp_max_c": 40.0,
                "flags": ["range:air_temp_min_c"],
            },
        ),
        (at(2), {"air_temp_min_c": 7.0, "air_temp_avg_c": 9.0, "air_temp_max_c": 10.0}),
    ]
    day = days_of(spark, rows)[D]
    assert (day.tmin_c, day.tavg_c, day.tmax_c) == (7.0, 9.0, 10.0)
    assert (day.minmax_hours, day.tavg_hours, day.hours_present) == (1, 1, 2)


def test_suspect_values_are_used(spark: SparkSession) -> None:
    # Consistency flags are mostly 0.1 °C rounding; FMI's daily values keep those hours.
    rows = [
        (
            at(1),
            {
                "air_temp_min_c": -17.0,
                "air_temp_avg_c": -16.5,
                "air_temp_max_c": -16.6,
                "flags": ["consistency:air_temp"],
            },
        ),
        (at(2), {"air_temp_avg_c": -16.0, "flags": ["stuck:air_temp_avg_c", "gap"]}),
    ]
    day = days_of(spark, rows)[D]
    assert (day.tmin_c, day.tmax_c, day.tavg_c, day.tavg_hours) == (-17.0, -16.6, -16.25, 2)


def test_precipitation_codes(spark: SparkSession) -> None:
    rows = [
        # FMI's "no precipitation" code; silver flags it as out of range. Thesis rule: 0.0.
        (at(7), {"precip_mm": -1.0, "flags": ["range:precip_mm"]}),
        (at(8), {"precip_mm": 0.0}),
        (at(9), {"precip_mm": 0.3}),
        (at(10), {"precip_mm": 250.0, "flags": ["range:precip_mm"]}),
        (at(12), {"precip_mm": -2.0, "flags": ["range:precip_mm"]}),  # not the code: dropped
        (at(11), {"precip_mm": None}),
    ]
    day = days_of(spark, rows)[D]
    assert (day.precip_mm, day.precip_hours) == (0.3, 3)


def test_no_precipitation_sensor_gives_null(spark: SparkSession) -> None:
    rows = [(at(h), {"air_temp_avg_c": 5.0, "precip_mm": None}) for h in range(7, 10)]
    day = days_of(spark, rows)[D]
    assert (day.precip_mm, day.precip_hours, day.tavg_hours) == (None, 0, 3)


def test_values_are_rounded(spark: SparkSession) -> None:
    rows = [(at(h), {"precip_mm": 0.1, "air_temp_avg_c": 1.0 / 3}) for h in range(7, 10)]
    day = days_of(spark, rows)[D]
    assert (day.precip_mm, day.tavg_c) == (0.3, 0.33)


def test_build_writes_a_partitioned_table(spark: SparkSession, tmp_path: Path) -> None:
    source, target = str(tmp_path / "silver"), str(tmp_path / "gold_daily")
    # 21:00 on D-1 and 01:00 on D: across the three windows, days D-1 and D.
    rows = [(at(h), {"air_temp_avg_c": 5.0}) for h in (-3, 1)]
    silver_rows(spark, rows).write.format("delta").save(source)
    assert daily.build(spark, source, target) == 2
    assert daily.build(spark, source, target) == 2  # a rebuild replaces, not appends
    table = daily.read_table(spark, target)
    assertSchemaEqual(table.schema, daily.DAILY_SCHEMA, ignoreNullable=False)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{target}`").collect()
    # Created once; each build after that only overwrites (no REPLACE TABLE).
    assert [r.operation for r in sorted(history, key=lambda r: r.version)] == [
        "CREATE TABLE",
        "WRITE",
        "WRITE",
    ]
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{target}`").first()
    assert detail.partitionColumns == ["year"]


def test_values_as_of_18_utc_use_the_tmax_window(spark: SparkSession) -> None:
    rows = [
        (at(-5), {"air_temp_avg_c": 1.0, "precip_mm": 0.5}),  # 19:00 on D-1: day D
        (at(18), {"air_temp_avg_c": 3.0, "precip_mm": 1.0}),  # 18:00 on D: day D
        (at(19), {"air_temp_avg_c": 9.0, "precip_mm": 4.0}),  # 19:00 on D: day D+1
    ]
    days = days_of(spark, rows)
    got = {
        d: (r.tavg_18utc_c, r.tavg_18utc_hours, r.precip_18utc_mm, r.precip_18utc_hours)
        for d, r in days.items()
        if r.tavg_18utc_hours
    }
    assert got == {D: (2.0, 2, 1.5, 2), D + timedelta(days=1): (9.0, 1, 4.0, 1)}


def test_a_day_of_no_precipitation_codes_is_zero(spark: SparkSession) -> None:
    rows = [(at(h), {"precip_mm": -1.0, "flags": ["range:precip_mm"]}) for h in range(7, 10)]
    day = days_of(spark, rows)[D]
    assert (day.precip_mm, day.precip_hours, day.precip_18utc_mm) == (0.0, 3, 0.0)


def test_windows_without_values_add_no_empty_days(spark: SparkSession) -> None:
    # 01:00 on D is in the precipitation window of D-1, but has no precipitation.
    days = days_of(spark, [(at(1), {"air_temp_avg_c": 5.0, "precip_mm": None})])
    assert list(days) == [D]


def test_the_latest_station_attributes_are_used(spark: SparkSession) -> None:
    # Renamed between two monthly silver loads: still one row per day, with the new name.
    old = silver_rows(spark, [(at(1), {"air_temp_avg_c": 5.0})]).withColumn(
        "station_name", F.lit("Old name")
    )
    new = silver_rows(spark, [(at(2), {"air_temp_avg_c": 6.0})])
    other = silver_rows(spark, [(at(1), {"air_temp_avg_c": 9.0})], station=STATION + 1)
    rows = daily.daily_frame(old.unionByName(new).unionByName(other)).collect()
    assert sorted((r.fmisid, r.date, r.station_name, r.tavg_c) for r in rows) == [
        (STATION, D, "Helsinki Kaisaniemi", 5.5),
        (STATION + 1, D, "Helsinki Kaisaniemi", 9.0),
    ]


def test_frame_has_the_table_types(spark: SparkSession) -> None:
    df = daily.daily_frame(silver_rows(spark, [(at(1), {"air_temp_avg_c": 5.0})]))
    assertSchemaEqual(df.schema, daily.DAILY_SCHEMA, ignoreNullable=True)
