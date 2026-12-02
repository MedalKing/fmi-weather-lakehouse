import math
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.testing import assertSchemaEqual

from fmi_lakehouse.transforms.gold import daily, features

A, B = 100971, 852678
START = date(2025, 6, 1)


def day_rows(
    spark: SparkSession, station: int, temps: list[float | None], *, start: date = START, **kw
) -> DataFrame:
    """Daily rows for one station on consecutive days; None leaves the day out.

    Each day has tmax = t, tmin = t - 5, tavg = t - 2 and precipitation 1.0 (in FMI's and
    in the 18 UTC windows), fully covered unless kw overrides a column for every day.
    """
    names = daily.DAILY_SCHEMA.fieldNames()
    rows = []
    for i, t in enumerate(temps):
        if t is None:
            continue
        d = start + timedelta(days=i)
        row = dict(
            fmisid=station,
            date=d,
            station_name=f"station {station}",
            tmax_c=t,
            tmin_c=t - 5,
            tavg_c=t - 2,
            precip_mm=1.0,
            tavg_18utc_c=t - 2,
            precip_18utc_mm=1.0,
            tavg_18utc_hours=24,
            precip_18utc_hours=24,
            hours_present=24,
            minmax_hours=24,
            tavg_hours=24,
            precip_hours=24,
            coverage_pct=100.0,
            year=d.year,
        )
        row.update(kw)
        rows.append(tuple(row.get(n) for n in names))
    return spark.createDataFrame(rows, daily.DAILY_SCHEMA)


def by_key(df: DataFrame) -> dict[tuple[int, date], object]:
    rows = df.collect()
    out = {(r.fmisid, r.date): r for r in rows}
    assert len(out) == len(rows)
    return out


def test_thesis_inputs_and_target(spark: SparkSession) -> None:
    rows = by_key(features.features_frame(day_rows(spark, A, [20.0, 22.0])))
    assert list(rows) == [(A, START)]  # the last day has no next day
    r = rows[(A, START)]
    assert (r.tmin_c, r.tavg_c, r.tmax_c, r.precip_mm, r.tmax_next_c) == (
        15.0,
        18.0,
        20.0,
        1.0,
        22.0,
    )
    angle = 2 * math.pi * (START.timetuple().tm_yday - 1) / 365.25
    assert math.isclose(r.dayofyear_sin, math.sin(angle))
    assert math.isclose(r.dayofyear_cos, math.cos(angle))


def test_lags_and_rolling_means(spark: SparkSession) -> None:
    temps = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0]
    rows = by_key(features.features_frame(day_rows(spark, A, temps)))
    first, seventh = rows[(A, START)], rows[(A, START + timedelta(days=6))]
    assert (first.tmax_lag1_c, first.tmax_lag2_c, first.tavg_mean_3d_c) == (None, None, None)
    assert seventh.tmax_lag1_c == 15.0
    assert seventh.tmax_lag2_c == 14.0
    assert seventh.tavg_lag1_c == 13.0
    assert seventh.tavg_mean_3d_c == 13.0  # tavg 12, 13, 14
    assert seventh.tavg_mean_7d_c == 11.0  # tavg 8 ... 14
    assert seventh.tmax_mean_7d_c == 13.0
    assert seventh.precip_sum_7d_mm == 7.0
    assert rows[(A, START + timedelta(days=5))].tavg_mean_7d_c is None  # only six days


def test_gaps_are_not_bridged(spark: SparkSession) -> None:
    # Day 3 is missing: day 2 has no target, and day 4 has no lag of one day.
    temps = [10.0, 11.0, 12.0, None, 14.0, 15.0, 16.0]
    rows = by_key(features.features_frame(day_rows(spark, A, temps)))
    assert (A, START + timedelta(days=2)) not in rows
    day4 = rows[(A, START + timedelta(days=4))]
    assert day4.tmax_lag1_c is None
    assert day4.tmax_lag2_c == 12.0  # two days back is there
    assert day4.tavg_mean_3d_c is None


def test_no_leakage_across_stations(spark: SparkSession) -> None:
    # B's days come right after A's: neither station's windows may see the other's.
    a = day_rows(spark, A, [10.0, 11.0])
    b = day_rows(spark, B, [30.0, 31.0], start=START + timedelta(days=2))
    rows = by_key(features.features_frame(a.unionByName(b)))
    assert set(rows) == {(A, START), (B, START + timedelta(days=2))}
    assert rows[(A, START)].tmax_next_c == 11.0
    assert rows[(B, START + timedelta(days=2))].tmax_lag1_c is None
    assert rows[(B, START + timedelta(days=2))].tmax_lag2_c is None


def test_inputs_are_the_values_as_of_18_utc(spark: SparkSession) -> None:
    # FMI's tavg and precipitation (windows ending after 18:00 UTC) are not used.
    df = day_rows(spark, A, [20.0, 22.0], tavg_c=99.0, precip_mm=99.0, tavg_18utc_c=17.5)
    r = by_key(features.features_frame(df))[(A, START)]
    assert (r.tavg_c, r.precip_mm) == (17.5, 1.0)

    poor = day_rows(spark, A, [20.0, 22.0], tavg_18utc_hours=19)
    assert by_key(features.features_frame(poor)) == {}


def test_poorly_covered_days_count_as_missing(spark: SparkSession) -> None:
    good = day_rows(spark, A, [10.0, 11.0])
    poor = day_rows(spark, A, [None, None, 12.0], minmax_hours=19)  # under 80 % of 24 hours
    rows = by_key(features.features_frame(good.unionByName(poor)))
    assert list(rows) == [(A, START)]  # day 1's target day is poorly covered

    no_gauge = day_rows(spark, A, [10.0, 11.0], precip_18utc_mm=None, precip_18utc_hours=0)
    r = by_key(features.features_frame(no_gauge))[(A, START)]
    assert (r.tmax_c, r.precip_mm) == (10.0, None)  # kept without precipitation


def test_split_matches_the_thesis(spark: SparkSession) -> None:
    edges = [
        date(2022, 12, 30),
        date(2022, 12, 31),
        date(2024, 6, 29),
        date(2024, 6, 30),
        date(2025, 12, 30),
        date(2025, 12, 31),  # after the thesis period: added by the monthly job
    ]
    df = spark.createDataFrame([(d,) for d in edges], "date date")
    splits = [r.split for r in df.select(features.split_of(df.date).alias("split")).collect()]
    assert splits == ["train", "validation", "validation", "test", "test", "recent"]

    # The thesis's Nuuksio row counts: every day of 2016-01-01 ... 2025-12-30.
    first, last = date(2016, 1, 1), date(2025, 12, 30)
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    df = spark.createDataFrame([(d,) for d in days], "date date")
    counts = {
        r.split: r["count"]
        for r in df.groupBy(features.split_of(df.date).alias("split")).count().collect()
    }
    assert counts == {"train": 2556, "validation": 547, "test": 549}


def test_build_writes_the_table(spark: SparkSession, tmp_path: Path) -> None:
    source, target = str(tmp_path / "daily"), str(tmp_path / "features")
    day_rows(spark, A, [10.0, 11.0, 12.0]).write.format("delta").save(source)
    assert features.build(spark, source, target) == 2
    assert features.build(spark, source, target) == 2  # a rebuild replaces, not appends
    table = features.read_table(spark, target)
    assertSchemaEqual(table.schema, features.FEATURES_SCHEMA, ignoreNullable=False)
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{target}`").first()
    assert detail.partitionColumns == ["year"]


def test_poorly_covered_days_inside_windows_count_as_missing(spark: SparkSession) -> None:
    # Day 2 is in daily but poorly covered: day 3's lag and 3-day mean must not use it.
    days = [
        day_rows(spark, A, [10.0, 11.0]),
        day_rows(spark, A, [None, None, 12.0], tavg_18utc_hours=19, minmax_hours=19),
        day_rows(spark, A, [None, None, None, 13.0, 14.0]),
    ]
    df = days[0].unionByName(days[1]).unionByName(days[2])
    r = by_key(features.features_frame(df))[(A, START + timedelta(days=3))]
    assert (r.tmax_lag1_c, r.tavg_lag1_c, r.tavg_mean_3d_c) == (None, None, None)
    assert r.tmax_lag2_c == 11.0


def test_poorly_covered_precipitation_is_null_but_the_row_stays(spark: SparkSession) -> None:
    df = day_rows(spark, A, [10.0, 11.0], precip_18utc_hours=19)
    r = by_key(features.features_frame(df))[(A, START)]
    assert (r.tmax_c, r.precip_mm) == (10.0, None)


def test_rolling_values_are_rounded(spark: SparkSession) -> None:
    temps = [10.0, 10.1, 10.3, 11.0]  # tavg 8.0, 8.1, 8.3: mean 8.1333...
    r = by_key(features.features_frame(day_rows(spark, A, temps)))[(A, START + timedelta(days=2))]
    assert r.tavg_mean_3d_c == 8.13
