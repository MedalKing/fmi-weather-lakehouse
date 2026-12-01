import gzip
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

from fmi_lakehouse.ingest import manifest, observations
from fmi_lakehouse.transforms import bronze

FIXTURE = Path(__file__).parent / "fixtures" / "observations_hourly_sample.xml"
ROWS_PER_MONTH = 2 * 3 * len(observations.PARAMETERS)  # stations x hours x parameters
JUNE_TIMES = (b"1748736000", b"1748739600", b"1748743200")  # 2025-06-01 00:00-02:00 UTC
JULY_TIMES = (b"1751328000", b"1751331600", b"1751335200")  # 2025-07-01 00:00-02:00 UTC


def add_month(raw: Path, month: str, xml: bytes) -> manifest.ManifestRow:
    """Store xml as a downloaded month, as the ingest script would."""
    path = observations.month_path(raw, observations.Month.parse(month))
    manifest.write_atomic(path, gzip.compress(xml, mtime=0))
    row = manifest.ManifestRow(
        dataset=observations.DATASET,
        partition=month,
        url=f"https://example.invalid/{month}",
        path=path.relative_to(raw).as_posix(),
        rows=6,
        sha256=manifest.sha256_of(path),
        fetched_at="2026-12-01T00:00:00Z",
    )
    manifest.upsert(raw / manifest.MANIFEST_NAME, row)
    return row


def july_xml() -> bytes:
    xml = FIXTURE.read_bytes()
    for june, july in zip(JUNE_TIMES, JULY_TIMES, strict=True):
        xml = xml.replace(june, july)
    return xml


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    return tmp_path / "raw"


@pytest.fixture
def target(tmp_path: Path) -> str:
    return str(tmp_path / "delta" / "bronze")


def test_schema_is_explicit(spark: SparkSession, raw: Path, target: str) -> None:
    bronze.ensure_table(spark, target)
    assertSchemaEqual(bronze.read_table(spark, target).schema, bronze.BRONZE_SCHEMA)
    row = add_month(raw, "2025-06", FIXTURE.read_bytes())
    bronze.load_month(spark, raw, row, target)
    assertSchemaEqual(bronze.read_table(spark, target).schema, bronze.BRONZE_SCHEMA)


def test_load_month(spark: SparkSession, raw: Path, target: str) -> None:
    row = add_month(raw, "2025-06", FIXTURE.read_bytes())
    assert bronze.load_month(spark, raw, row, target) == ROWS_PER_MONTH

    df = bronze.read_table(spark, target)
    kaisaniemi_ta = df.where("fmisid = 100971 AND parameter = 'TA_PT1H_AVG'").select(
        "fmisid", "ts_utc", "parameter", "value", "source_month", "year", "month"
    )
    assertDataFrameEqual(
        kaisaniemi_ta,
        [
            Row(
                fmisid=100971,
                ts_utc=datetime(2025, 6, 1, h, tzinfo=UTC).replace(tzinfo=None),
                parameter="TA_PT1H_AVG",
                value=v,
                source_month="2025-06",
                year=2025,
                month=6,
            )
            for h, v in [(0, 9.7), (1, 9.2), (2, 9.0)]
        ],
    )
    meta = df.select("source_path", "source_url", "source_sha256").distinct().collect()
    assert meta == [Row(source_path=row.path, source_url=row.url, source_sha256=row.sha256)]
    # NaN in the response is stored as null, not as a NaN double.
    harmaja_pra = df.where("fmisid = 100996 AND parameter = 'PRA_PT1H_ACC'")
    assert harmaja_pra.where(F.col("value").isNull()).count() == 3
    assert df.where(F.isnan("value")).count() == 0


def test_reload_is_idempotent(spark: SparkSession, raw: Path, target: str) -> None:
    june = add_month(raw, "2025-06", FIXTURE.read_bytes())
    bronze.load_month(spark, raw, june, target)
    assert bronze.load_month(spark, raw, june, target) is None  # same checksum: skipped
    assert bronze.load_month(spark, raw, june, target, force=True) == ROWS_PER_MONTH
    assert bronze.read_table(spark, target).count() == ROWS_PER_MONTH


def test_reload_replaces_only_its_month(spark: SparkSession, raw: Path, target: str) -> None:
    june = add_month(raw, "2025-06", FIXTURE.read_bytes())
    july = add_month(raw, "2025-07", july_xml())
    bronze.load_month(spark, raw, june, target)
    bronze.load_month(spark, raw, july, target)

    # A re-downloaded June with a changed value has a new checksum, so it is reloaded.
    june = add_month(raw, "2025-06", FIXTURE.read_bytes().replace(b"9.7 10.0 9.4", b"9.8 10.0 9.4"))
    assert bronze.load_month(spark, raw, june, target) == ROWS_PER_MONTH

    df = bronze.read_table(spark, target)
    assert df.count() == 2 * ROWS_PER_MONTH
    counts = {(r.year, r.month): r["count"] for r in df.groupBy("year", "month").count().collect()}
    assert counts == {(2025, 6): ROWS_PER_MONTH, (2025, 7): ROWS_PER_MONTH}
    first = df.where("fmisid = 100971 AND parameter = 'TA_PT1H_AVG' AND hour(ts_utc) = 0")
    assert sorted(r.value for r in first.collect()) == [9.7, 9.8]  # July kept, June replaced
    june_month, july_month = observations.Month(2025, 6), observations.Month(2025, 7)
    assert bronze.loaded_checksum(spark, target, june_month) == june.sha256
    assert bronze.loaded_checksum(spark, target, july_month) == july.sha256
    assert bronze.loaded_checksum(spark, target, observations.Month(2025, 8)) is None


def test_checksum_mismatch_fails(spark: SparkSession, raw: Path, target: str) -> None:
    row = add_month(raw, "2025-06", FIXTURE.read_bytes())
    (raw / row.path).write_bytes(gzip.compress(july_xml(), mtime=0))
    with pytest.raises(PySparkException, match="checksum mismatch"):
        bronze.load_month(spark, raw, row, target)
    assert bronze.read_table(spark, target).count() == 0


def test_rows_outside_the_month_are_rejected(spark: SparkSession, raw: Path, target: str) -> None:
    row = add_month(raw, "2025-06", july_xml())  # July data filed as June
    with pytest.raises(PySparkException):
        bronze.load_month(spark, raw, row, target)
    assert bronze.read_table(spark, target).count() == 0


def test_manifest_months(raw: Path) -> None:
    add_month(raw, "2025-07", july_xml())
    add_month(raw, "2025-06", FIXTURE.read_bytes())
    assert [r.partition for r in bronze.manifest_months(raw)] == ["2025-06", "2025-07"]
    assert [r.partition for r in bronze.manifest_months(raw, "2025-07")] == ["2025-07"]
    with pytest.raises(ValueError, match="not in the manifest: 2025-08"):
        bronze.manifest_months(raw, "2025-07:2025-08")
