"""Bronze: raw monthly multipointcoverage files -> one long Delta table.

One row per station, hour and parameter, as FMI sent it (NaN becomes null; nothing is
deduplicated or filtered), plus where the row came from. The table is partitioned by
``year, month`` of each row's UTC timestamp.

Each month is written with ``replaceWhere`` on its partition, not appended: re-loading a
month (after a re-download, or a failed run) replaces exactly that month and leaves the
others alone, so the load is idempotent. A month whose file checksum is already in the
table is skipped unless ``force`` is set.

    python -m fmi_lakehouse.transforms.bronze --raw data/raw --target data/delta/bronze
    python -m fmi_lakehouse.transforms.bronze --months 2025-06 --raw data/raw --target ...

``--target`` is a path (contains "/") or a table name such as ``catalog.schema.table``.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fmi_lakehouse import coverage
from fmi_lakehouse.ingest import manifest, observations

if TYPE_CHECKING:
    import pyarrow as pa

BRONZE_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("ts_utc", TimestampType(), nullable=False),
        StructField("parameter", StringType(), nullable=False),
        StructField("value", DoubleType(), nullable=True),
        StructField("source_month", StringType(), nullable=False),  # YYYY-MM
        StructField("source_path", StringType(), nullable=False),  # relative to the raw dir
        StructField("source_url", StringType(), nullable=False),
        StructField("source_sha256", StringType(), nullable=False),
        StructField("loaded_at", TimestampType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
        StructField("month", IntegerType(), nullable=False),
    ]
)
PARTITION_COLUMNS = ["year", "month"]


PARSED_SCHEMA = "fmisid int, ts_utc timestamp, parameter string, value double, year int, month int"
BATCH_ROWS = 100_000


def parse_batches(batches: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
    """mapInArrow function: (content, sha256) batches -> PARSED_SCHEMA batches.

    Each input row is one gzipped multipointcoverage file. Fails if a file's checksum
    differs from the manifest's. Output comes in batches of BATCH_ROWS rows, so a month
    (about 1.7 M rows) never has to fit in memory as Python objects at once.
    """
    import pyarrow as pa

    schema = pa.schema(
        [
            ("fmisid", pa.int32()),
            ("ts_utc", pa.timestamp("us", tz="UTC")),
            ("parameter", pa.string()),
            ("value", pa.float64()),
            ("year", pa.int32()),
            ("month", pa.int32()),
        ]
    )

    def flush(columns: list[list]) -> pa.RecordBatch:
        batch = pa.RecordBatch.from_arrays(
            [pa.array(c, type=f.type) for c, f in zip(columns, schema, strict=True)],
            schema=schema,
        )
        for c in columns:
            c.clear()
        return batch

    columns: list[list] = [[] for _ in schema]
    for batch in batches:
        for content, sha256 in zip(
            batch.column("content").to_pylist(), batch.column("sha256").to_pylist(), strict=True
        ):
            actual = hashlib.sha256(content).hexdigest()
            if actual != sha256:
                raise ValueError(f"checksum mismatch: manifest {sha256}, file {actual}")
            for obs in coverage.parse(gzip.decompress(content)):
                # year/month come from the UTC timestamp here, so they don't depend on the
                # session time zone.
                for column, value in zip(
                    columns, (*obs, obs.ts_utc.year, obs.ts_utc.month), strict=True
                ):
                    column.append(value)
                if len(columns[0]) >= BATCH_ROWS:
                    yield flush(columns)
    if columns[0]:
        yield flush(columns)


def _is_path(target: str) -> bool:
    return "/" in target


def ensure_table(spark: SparkSession, target: str) -> None:
    """Create the bronze table with the explicit schema and partitioning if it is missing."""
    from delta.tables import DeltaTable

    builder = DeltaTable.createIfNotExists(spark)
    builder = builder.location(target) if _is_path(target) else builder.tableName(target)
    builder.addColumns(BRONZE_SCHEMA).partitionedBy(*PARTITION_COLUMNS).execute()


def read_table(spark: SparkSession, target: str) -> DataFrame:
    if _is_path(target):
        return spark.read.format("delta").load(target)
    return spark.table(target)


def loaded_checksum(spark: SparkSession, target: str, month: observations.Month) -> str | None:
    """The source_sha256 of the file a month was loaded from, or None if it isn't loaded.

    Reads only that month's partition, so the check costs the same however many months
    the table holds.
    """
    rows = (
        read_table(spark, target)
        .where((F.col("year") == month.year) & (F.col("month") == month.month))
        .select("source_sha256")
        .distinct()
        .limit(2)
        .collect()
    )
    return rows[0][0] if len(rows) == 1 else None


def month_frame(spark: SparkSession, raw_dir: Path, row: manifest.ManifestRow) -> DataFrame:
    """The bronze rows for one manifest row, in BRONZE_SCHEMA."""
    # mapInArrow streams its output in BATCH_ROWS batches. A plain Python UDTF doesn't:
    # in a lateral join it copies the input row (the whole 2 MB file) onto every output
    # row, and with a table argument a month still needed about 3 GB of driver heap
    # locally, where this works in the default 1 GB.
    parsed = (
        spark.read.format("binaryFile")
        .load(str(raw_dir / row.path))
        .select("content", F.lit(row.sha256).alias("sha256"))
        .mapInArrow(parse_batches, PARSED_SCHEMA)
    )
    return parsed.select(
        F.col("fmisid"),
        F.col("ts_utc"),
        F.col("parameter"),
        F.col("value"),
        F.lit(row.partition).alias("source_month"),
        F.lit(row.path).alias("source_path"),
        F.lit(row.url).alias("source_url"),
        F.lit(row.sha256).alias("source_sha256"),
        F.current_timestamp().alias("loaded_at"),
        F.col("year"),
        F.col("month"),
    )


def load_month(
    spark: SparkSession,
    raw_dir: Path,
    row: manifest.ManifestRow,
    target: str,
    *,
    force: bool = False,
) -> int | None:
    """Replace one month in bronze. Returns its row count, or None if already loaded."""
    ensure_table(spark, target)
    month = observations.Month.parse(row.partition)
    if not force and loaded_checksum(spark, target, month) == row.sha256:
        return None
    writer = (
        month_frame(spark, raw_dir, row)
        .write.format("delta")
        .mode("overwrite")
        # Only this month's partition is replaced. year/month come from each row's
        # timestamp, so Delta rejects the write if any row falls outside the month.
        .option("replaceWhere", f"year = {month.year} AND month = {month.month}")
    )
    if _is_path(target):
        writer.save(target)
    else:
        writer.saveAsTable(target)
    return (
        read_table(spark, target)
        .where((F.col("year") == month.year) & (F.col("month") == month.month))
        .count()
    )


def manifest_months(raw_dir: Path, months: str | None = None) -> list[manifest.ManifestRow]:
    """The observation rows in the manifest, optionally limited to a YYYY-MM[:YYYY-MM] spec."""
    rows = [
        r
        for r in manifest.read(raw_dir / manifest.MANIFEST_NAME)
        if r.dataset == observations.DATASET
    ]
    if months is not None:
        wanted = {str(m) for m in observations.month_range(months)}
        missing = wanted - {r.partition for r in rows}
        if missing:
            raise ValueError(f"not in the manifest: {', '.join(sorted(missing))}")
        rows = [r for r in rows if r.partition in wanted]
    return sorted(rows, key=lambda r: r.partition)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw", type=Path, default=Path("data/raw"), help="raw data directory")
    parser.add_argument("--target", default="data/delta/bronze", help="Delta path or table name")
    parser.add_argument("--months", help="YYYY-MM or YYYY-MM:YYYY-MM (default: all in manifest)")
    parser.add_argument("--force", action="store_true", help="reload months already loaded")
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-bronze")
    for row in manifest_months(args.raw, args.months):
        count = load_month(spark, args.raw, row, args.target, force=args.force)
        if count is None:
            print(f"{row.partition}: already loaded, skipped")
        else:
            print(f"{row.partition}: {count} rows", flush=True)


if __name__ == "__main__":
    main()
