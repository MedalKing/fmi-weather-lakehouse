from datetime import datetime, timedelta
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from fmi_lakehouse.ingest.observations import Month
from fmi_lakehouse.transforms import bronze as bronze_mod
from fmi_lakehouse.transforms import silver

JUNE, JULY = Month(2025, 6), Month(2025, 7)
LOADED = datetime(2026, 12, 1, 8)
KAISANIEMI, HARMAJA, OTHER = 100971, 100996, 101003  # OTHER is not in the station list


def bronze_rows(
    spark: SparkSession,
    rows: list[tuple[int, datetime, str, float | None]],
    *,
    loaded_at: datetime = LOADED,
    sha: str = "a" * 64,
) -> DataFrame:
    """Bronze rows (fmisid, ts_utc, parameter, value) with the metadata filled in."""
    full = [
        (
            fmisid,
            ts,
            parameter,
            value,
            f"{ts:%Y-%m}",
            f"observations_hourly/{ts:%Y-%m}.xml.gz",
            "https://example.invalid/",
            sha,
            loaded_at,
            ts.year,
            ts.month,
        )
        for fmisid, ts, parameter, value in rows
    ]
    return spark.createDataFrame(full, bronze_mod.BRONZE_SCHEMA)


def stations(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [
            (
                KAISANIEMI,
                "Helsinki Kaisaniemi",
                60.17523,
                24.94459,
                "Helsinki",
                "02978",
                None,
                None,
            ),
            (HARMAJA, "Helsinki Harmaja", 60.10512, 24.97539, "Helsinki", "02795", None, None),
        ],
        silver.STATIONS_SCHEMA,
    )


def hour(month: Month, h: int, minute: int = 0) -> datetime:
    return datetime(month.year, month.month, 1, h, minute)


def month_of_data(spark: SparkSession, month: Month, temp: float = 9.7) -> DataFrame:
    return bronze_rows(
        spark,
        [
            (KAISANIEMI, hour(month, 0), "TA_PT1H_AVG", temp),
            (KAISANIEMI, hour(month, 0), "PRA_PT1H_ACC", 0.0),
            (KAISANIEMI, hour(month, 1), "TA_PT1H_AVG", 9.2),
            (HARMAJA, hour(month, 0), "TA_PT1H_AVG", 10.1),
            (HARMAJA, hour(month, 0), "PRA_PT1H_ACC", None),
        ],
    )


def test_pivot_dedupe_and_hour_filter(spark: SparkSession) -> None:
    older = bronze_rows(
        spark,
        [(KAISANIEMI, hour(JUNE, 0), "TA_PT1H_AVG", 1.0)],
        loaded_at=datetime(2026, 1, 1),
    )
    bronze = (
        month_of_data(spark, JUNE)
        .unionByName(older)
        .unionByName(
            bronze_rows(
                spark,
                [
                    (KAISANIEMI, hour(JUNE, 0), "WAWA_PT1H_RANK", 61.0),
                    (OTHER, hour(JUNE, 0, minute=10), "TA_PT1H_AVG", 5.0),  # off the hour: dropped
                ],
            )
        )
    )
    out = silver.silver_frame(bronze, stations(spark))
    assertSchemaEqual(out.schema, silver.SILVER_SCHEMA, ignoreNullable=True)
    assertDataFrameEqual(
        out.select(
            "fmisid",
            "ts_utc",
            "air_temp_avg_c",
            "precip_mm",
            "present_weather_code",
            "air_temp_max_c",
        ),
        [
            Row(
                fmisid=KAISANIEMI,
                ts_utc=hour(JUNE, 0),
                air_temp_avg_c=9.7,
                precip_mm=0.0,
                present_weather_code=61,
                air_temp_max_c=None,
            ),
            Row(
                fmisid=KAISANIEMI,
                ts_utc=hour(JUNE, 1),
                air_temp_avg_c=9.2,
                precip_mm=None,
                present_weather_code=None,
                air_temp_max_c=None,
            ),
            Row(
                fmisid=HARMAJA,
                ts_utc=hour(JUNE, 0),
                air_temp_avg_c=10.1,
                precip_mm=None,
                present_weather_code=None,
                air_temp_max_c=None,
            ),
        ],
    )


def test_station_attributes_via_broadcast_join(spark: SparkSession) -> None:
    bronze = month_of_data(spark, JUNE).unionByName(
        bronze_rows(spark, [(OTHER, hour(JUNE, 0), "TA_PT1H_AVG", 5.0)])
    )
    out = silver.silver_frame(bronze, stations(spark))
    assert "BroadcastHashJoin" in out._jdf.queryExecution().executedPlan().toString()
    assertDataFrameEqual(
        out.select("fmisid", "station_name", "region", "in_station_list").distinct(),
        [
            Row(
                fmisid=KAISANIEMI,
                station_name="Helsinki Kaisaniemi",
                region="Helsinki",
                in_station_list=True,
            ),
            Row(
                fmisid=HARMAJA,
                station_name="Helsinki Harmaja",
                region="Helsinki",
                in_station_list=True,
            ),
            Row(fmisid=OTHER, station_name=None, region=None, in_station_list=False),
        ],
    )


def test_read_stations(spark: SparkSession, tmp_path: Path) -> None:
    path = tmp_path / "network-121.csv"
    path.write_text(
        "fmisid,name,latitude,longitude,region,wmo,active_from,active_to\n"
        "100971,Helsinki Kaisaniemi,60.17523,24.94459,Helsinki,02978,1844-01-01T00:00:00Z,\n",
        encoding="utf-8",
    )
    df = silver.read_stations(spark, str(path))
    assertSchemaEqual(df.schema, silver.STATIONS_SCHEMA, ignoreNullable=True)
    row = df.first()
    assert (row.fmisid, row.wmo, row.active_to) == (KAISANIEMI, "02978", None)


@pytest.fixture
def target(tmp_path: Path) -> str:
    return str(tmp_path / "silver")


def test_merge_rerun_changes_nothing(spark: SparkSession, target: str) -> None:
    bronze = month_of_data(spark, JUNE)
    assert silver.merge_month(spark, bronze, stations(spark), target, JUNE) == (3, 0, 0)
    first = silver.read_table(spark, target).collect()
    versions = DeltaTable.forPath(spark, target).history().count()
    assert silver.merge_month(spark, bronze, stations(spark), target, JUNE) == (0, 0, 0)
    assertDataFrameEqual(silver.read_table(spark, target), first)  # updated_at unchanged too
    # No MERGE ran, so no files were rewritten and the table has no new version.
    assert DeltaTable.forPath(spark, target).history().count() == versions
    assertSchemaEqual(silver.read_table(spark, target).schema, silver.SILVER_SCHEMA)


def test_merge_updates_changed_and_deletes_removed_hours(spark: SparkSession, target: str) -> None:
    silver.merge_month(spark, month_of_data(spark, JUNE), stations(spark), target, JUNE)
    changed = month_of_data(spark, JUNE, temp=9.8).where(
        ~(F.col("fmisid") == HARMAJA)  # Harmaja's hour is gone from the new download
    )
    assert silver.merge_month(spark, changed, stations(spark), target, JUNE) == (0, 1, 1)
    rows = silver.read_table(spark, target).orderBy("ts_utc").collect()
    assert [(r.fmisid, r.ts_utc.hour, r.air_temp_avg_c) for r in rows] == [
        (KAISANIEMI, 0, 9.8),
        (KAISANIEMI, 1, 9.2),
    ]


def test_late_month_leaves_other_months_alone(spark: SparkSession, target: str) -> None:
    bronze = month_of_data(spark, JULY)
    silver.merge_month(spark, bronze, stations(spark), target, JULY)
    july = silver.read_table(spark, target).collect()

    # June arrives later, and bronze now holds both months.
    bronze = bronze.unionByName(month_of_data(spark, JUNE))
    assert silver.merge_month(spark, bronze, stations(spark), target, JUNE) == (3, 0, 0)
    table = silver.read_table(spark, target)
    assert table.count() == 6
    assertDataFrameEqual(table.where("month = 7"), july)


def test_merging_a_month_missing_from_bronze_fails(spark: SparkSession, target: str) -> None:
    bronze = month_of_data(spark, JUNE)
    silver.merge_month(spark, bronze, stations(spark), target, JUNE)
    with pytest.raises(ValueError, match="2025-07 has no hourly rows in bronze"):
        silver.merge_month(spark, bronze, stations(spark), target, JULY)
    assert silver.read_table(spark, target).count() == 3


def test_bronze_months(spark: SparkSession) -> None:
    bronze = month_of_data(spark, JULY).unionByName(month_of_data(spark, JUNE))
    assert silver.bronze_months(bronze) == [JUNE, JULY]


def test_flags_look_back_into_the_previous_month(spark: SparkSession, target: str) -> None:
    def temps(start: datetime) -> DataFrame:
        return bronze_rows(
            spark,
            [(KAISANIEMI, start + timedelta(hours=h), "TA_PT1H_AVG", 5.0) for h in range(3)],
        )

    june_end, july_start = datetime(2025, 6, 30, 21), datetime(2025, 7, 1, 0)
    bronze = temps(june_end).unionByName(temps(july_start))
    silver.merge_month(spark, bronze, stations(spark), target, JUNE)
    silver.merge_month(spark, bronze, stations(spark), target, JULY)

    july = silver.read_table(spark, target).where("month = 7").collect()
    # Three hours in July alone are not stuck; with June's last three hours they are six.
    assert [r.qc_flags for r in july] == [["stuck:air_temp_avg_c"]] * 3
    assert {r.hours_since_previous for r in july} == {1}


def test_same_load_duplicates_prefer_a_value(spark: SparkSession) -> None:
    # Same loaded_at and source_sha256: the duplicate shape one file would produce.
    bronze = bronze_rows(
        spark,
        [
            (KAISANIEMI, hour(JUNE, 0), "TA_PT1H_AVG", None),
            (KAISANIEMI, hour(JUNE, 0), "TA_PT1H_AVG", 12.3),
        ],
    )
    out = silver.silver_frame(bronze, stations(spark)).collect()
    assert [r.air_temp_avg_c for r in out] == [12.3]


def test_seconds_past_the_hour_are_dropped(spark: SparkSession) -> None:
    bronze = bronze_rows(
        spark,
        [
            (KAISANIEMI, hour(JUNE, 0), "TA_PT1H_AVG", 9.7),
            (KAISANIEMI, hour(JUNE, 1) + timedelta(seconds=30), "TA_PT1H_AVG", 9.2),
        ],
    )
    assert silver.silver_frame(bronze, stations(spark)).count() == 1


def test_session_time_zone_does_not_matter(spark: SparkSession) -> None:
    bronze = month_of_data(spark, JUNE)

    def hashes() -> list[tuple[int, int, int]]:
        rows = silver.silver_frame(bronze, stations(spark)).select(
            "fmisid", F.unix_micros("ts_utc").alias("us"), "row_hash"
        )
        return sorted(tuple(r) for r in rows.collect())

    in_utc = hashes()
    try:
        # +05:30: minute() would see every UTC hour as :30.
        spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
        in_kolkata = hashes()
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert len(in_utc) == 3
    assert in_kolkata == in_utc


def test_changed_station_attributes_update_rows(spark: SparkSession, target: str) -> None:
    bronze = month_of_data(spark, JUNE)
    silver.merge_month(spark, bronze, stations(spark), target, JUNE)
    renamed = stations(spark).withColumn(
        "name", F.when(F.col("fmisid") == KAISANIEMI, "Kaisaniemi").otherwise(F.col("name"))
    )
    assert silver.merge_month(spark, bronze, renamed, target, JUNE) == (0, 2, 0)


def test_off_the_hour_only_month_fails_and_creates_nothing(
    spark: SparkSession, tmp_path: Path
) -> None:
    bronze = bronze_rows(spark, [(KAISANIEMI, hour(JUNE, 0, minute=10), "TA_PT1H_AVG", 9.7)])
    target = str(tmp_path / "never")
    with pytest.raises(ValueError, match="2025-06 has no hourly rows"):
        silver.merge_month(spark, bronze, stations(spark), target, JUNE)
    assert not Path(target).exists()


def test_duplicate_stations_fail(spark: SparkSession, target: str) -> None:
    doubled = stations(spark).unionByName(stations(spark).where(f"fmisid = {HARMAJA}"))
    with pytest.raises(ValueError, match=f"duplicate fmisids: \\[{HARMAJA}\\]"):
        silver.merge_month(spark, month_of_data(spark, JUNE), doubled, target, JUNE)


def test_changed_months_include_the_month_after() -> None:
    a, b = silver.Inputs("a", "s"), silver.Inputs("b", "s")
    may, aug = Month(2025, 5), Month(2025, 8)
    current = {may: a, JUNE: a, JULY: a, aug: a}
    assert silver.changed_months(current, {}) == [may, JUNE, JULY, aug]
    assert silver.changed_months(current, dict(current)) == []
    # June reloaded: June and July (whose flags look back into June).
    assert silver.changed_months({**current, JUNE: b}, current) == [JUNE, JULY]
    # A new station list changes every month.
    restationed = {m: silver.Inputs("a", "t") for m in current}
    assert silver.changed_months(restationed, current) == [may, JUNE, JULY, aug]
    # The last month changed: there is no month after it.
    assert silver.changed_months({**current, aug: b}, current) == [aug]


def test_main_merges_only_changed_months(
    spark: SparkSession, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    bronze_path, target = str(tmp_path / "bronze"), str(tmp_path / "silver")
    stations_csv = tmp_path / "stations.csv"
    stations(spark).toPandas().to_csv(stations_csv, index=False)
    june, july = month_of_data(spark, JUNE), month_of_data(spark, JULY)
    june.unionByName(july).write.format("delta").partitionBy("year", "month").save(bronze_path)
    args = ["--bronze", bronze_path, "--stations", str(stations_csv), "--target", target]

    silver.main(args)
    assert "2 of 2 months to merge" in capsys.readouterr().out
    silver.main(args)
    assert "0 of 2 months to merge" in capsys.readouterr().out
    recorded = silver.read_sources(spark, target)
    assert set(recorded) == {JUNE, JULY}

    # June reloaded from a new file: June and July are merged again.
    reloaded = month_of_data(spark, JUNE, temp=12.0).withColumn("source_sha256", F.lit("b" * 64))
    reloaded.write.format("delta").mode("overwrite").option(
        "replaceWhere", "year = 2025 AND month = 6"
    ).save(bronze_path)
    silver.main(args)
    out = capsys.readouterr().out
    assert "2 of 2 months to merge" in out
    assert "2025-06: 0 inserted, 1 updated, 0 deleted" in out


def test_relative_paths_through_silver_and_gold(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Silver and gold with the CLIs' relative defaults, from a working directory that
    isn't the Spark JVM's: the station CSV, the MERGE, silver_sources and gold's
    DESCRIBE DETAIL check all get absolute paths."""
    from fmi_lakehouse.transforms.gold import daily, dq

    monkeypatch.chdir(tmp_path)
    Path("data/raw/stations").mkdir(parents=True)
    stations(spark).toPandas().to_csv("data/raw/stations/network-121.csv", index=False)
    month_of_data(spark, JUNE).write.format("delta").partitionBy("year", "month").save(
        str(tmp_path / "data/delta/bronze")
    )
    silver.main(
        [
            "--bronze", "data/delta/bronze",
            "--stations", "data/raw/stations/network-121.csv",
            "--target", "data/delta/silver",
        ]
    )  # fmt: skip
    assert silver.read_table(spark, "data/delta/silver").count() == 3
    assert set(silver.read_sources(spark, "data/delta/silver")) == {JUNE}
    assert daily.build(spark, "data/delta/silver", "data/delta/gold_daily") > 0
    assert dq.build(spark, "data/delta/silver", "data/delta/gold_dq") == 2  # two stations
