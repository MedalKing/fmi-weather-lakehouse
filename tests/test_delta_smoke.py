"""Smoke test: local Spark can write and read a partitioned Delta table."""

from datetime import datetime

from pyspark.sql import Row
from pyspark.testing import assertDataFrameEqual


def test_delta_round_trip(spark, tmp_path):
    path = str(tmp_path / "smoke")
    rows = [
        Row(fmisid=100971, ts_utc=datetime(2016, 1, 1, 0), year=2016, month=1, value=-3.5),
        Row(fmisid=100971, ts_utc=datetime(2016, 1, 1, 1), year=2016, month=1, value=-3.9),
    ]
    df = spark.createDataFrame(rows)

    df.write.format("delta").partitionBy("year", "month").save(path)

    assertDataFrameEqual(spark.read.format("delta").load(path), df)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").collect()
    assert history[0]["operation"] == "WRITE"
