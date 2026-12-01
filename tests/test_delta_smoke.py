"""Smoke test: local Spark can write and read a partitioned Delta table."""

from datetime import UTC, datetime

from pyspark.sql import Row
from pyspark.testing import assertDataFrameEqual


def test_delta_round_trip(spark, tmp_path):
    path = str(tmp_path / "smoke")
    rows = [
        Row(fmisid=100971, ts_utc=datetime(2016, 1, 1, h, tzinfo=UTC), year=2016, month=1, value=v)
        for h, v in [(0, -3.5), (1, -3.9)]
    ]
    df = spark.createDataFrame(rows)

    df.write.format("delta").partitionBy("year", "month").save(path)

    result = spark.read.format("delta").load(path)
    assertDataFrameEqual(result, df)
    # Aware datetimes are stored as UTC whatever the host time zone is (session tz is UTC).
    first = result.selectExpr("date_format(min(ts_utc), 'yyyy-MM-dd HH:mm') AS ts").first()
    assert first["ts"] == "2016-01-01 00:00"
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect()
    assert history[0]["operation"] == "WRITE"
