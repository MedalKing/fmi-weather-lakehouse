"""Silver: bronze long rows -> one typed row per station and hour, merged incrementally.

Steps, per month:
1. Keep on-the-hour rows only. The hourly query occasionally returns rows at minute
   offsets (in 2021-06, Helsinki-Vantaa has 14,624 of them); they are not hourly values.
2. Deduplicate on (fmisid, ts_utc, parameter), keeping the most recently loaded row.
3. Pivot long -> wide with an explicit parameter list, renaming to columns with units.
4. Join the station list (a few hundred rows) with a broadcast join. Stations that
   report data but are not in network 121 are kept, with null station attributes and
   ``in_station_list = false``.
5. Add data-quality flags (``fmi_lakehouse.transforms.quality``). The gap and stuck
   checks look back into the previous month, read from silver; load months in order, or
   re-run the month after one that arrived late.
6. Compare with the month already in silver: new station-hours, rows whose values
   changed (``row_hash``) and station-hours no longer in bronze.
7. MERGE only those changes on (fmisid, ts_utc), restricted to the month's partition.
   Without changes there is no MERGE and no new table version, so re-running a month
   changes nothing, not even files. (A MERGE of the whole month with
   ``whenNotMatchedBySourceDelete`` would rewrite all of the month's files every time.)

Which months: ``--months changed`` (the default) merges only the months whose inputs
changed since they were last merged, plus the month after each (its flags look back
into it). A month's inputs are its bronze source file (``source_sha256``) and the station
list; after each merge, both checksums are recorded in a small table next to silver
(``<target>_sources``). So a scheduled run after one new month merges two months, not
all of them, and a run with nothing new merges none. ``--months all`` or a
``YYYY-MM[:YYYY-MM]`` range merges those months whatever changed.

    python -m fmi_lakehouse.transforms.silver --bronze data/delta/bronze \\
        --stations data/raw/stations/network-121.csv --target data/delta/silver

``--bronze`` and ``--target`` are paths (containing "/") or table names.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from typing import NamedTuple

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DataType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fmi_lakehouse.ingest import observations
from fmi_lakehouse.transforms import quality
from fmi_lakehouse.transforms.paths import location


class Measure(NamedTuple):
    parameter: str  # FMI parameter name in bronze
    column: str  # silver column
    type: DataType


# Units as documented by FMI for the hourly parameters. Values are kept as FMI reports
# them; the hourly data has no special codes (precipitation is 0.0 or an amount).
MEASURES = (
    Measure("TA_PT1H_AVG", "air_temp_avg_c", DoubleType()),
    Measure("TA_PT1H_MAX", "air_temp_max_c", DoubleType()),
    Measure("TA_PT1H_MIN", "air_temp_min_c", DoubleType()),
    Measure("RH_PT1H_AVG", "rel_humidity_avg_pct", DoubleType()),
    Measure("WS_PT1H_AVG", "wind_speed_avg_ms", DoubleType()),
    Measure("WS_PT1H_MAX", "wind_speed_max_ms", DoubleType()),
    Measure("WS_PT1H_MIN", "wind_speed_min_ms", DoubleType()),
    Measure("WD_PT1H_AVG", "wind_dir_avg_deg", DoubleType()),
    Measure("PRA_PT1H_ACC", "precip_mm", DoubleType()),
    Measure("PRI_PT1H_MAX", "precip_intensity_max_mmh", DoubleType()),
    Measure("PA_PT1H_AVG", "pressure_avg_hpa", DoubleType()),
    Measure("WAWA_PT1H_RANK", "present_weather_code", IntegerType()),
)
assert tuple(m.parameter for m in MEASURES) == observations.PARAMETERS

STATIONS_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("region", StringType()),
        StructField("wmo", StringType()),
        StructField("active_from", StringType()),
        StructField("active_to", StringType()),
    ]
)

SILVER_SCHEMA = StructType(
    [
        StructField("fmisid", IntegerType(), nullable=False),
        StructField("ts_utc", TimestampType(), nullable=False),
        *(StructField(m.column, m.type) for m in MEASURES),
        StructField("station_name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("region", StringType()),
        StructField("wmo", StringType()),
        StructField("in_station_list", BooleanType(), nullable=False),
        StructField("hours_since_previous", IntegerType()),
        StructField("qc_flags", ArrayType(StringType(), containsNull=False), nullable=False),
        # xxhash64 of all columns above: 8 bytes, against 64 characters for SHA-256. It
        # only compares a key's old and new values, so collisions are not a concern.
        StructField("row_hash", LongType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("year", IntegerType(), nullable=False),
        StructField("month", IntegerType(), nullable=False),
    ]
)
PARTITION_COLUMNS = ["year", "month"]
HASHED_COLUMNS = [f.name for f in SILVER_SCHEMA.fields][:-4]  # up to qc_flags
BASE_COLUMNS = HASHED_COLUMNS[: HASHED_COLUMNS.index("in_station_list") + 1]  # before QC


def _is_path(target: str) -> bool:
    return "/" in target


def read_table(spark: SparkSession, target: str) -> DataFrame:
    if _is_path(target):
        return spark.read.format("delta").load(location(target))
    return spark.table(target)


def read_stations(spark: SparkSession, path: str) -> DataFrame:
    """The flattened station list from ingest, with an explicit schema."""
    return spark.read.csv(path, header=True, schema=STATIONS_SCHEMA, enforceSchema=False)


def on_the_hour(bronze: DataFrame) -> DataFrame:
    # Epoch arithmetic, not minute()/second(): those use the session time zone, where an
    # offset like +05:30 would make every UTC hour look like :30.
    return bronze.where(F.unix_micros("ts_utc") % 3_600_000_000 == 0)


def deduplicate(bronze: DataFrame) -> DataFrame:
    """One row per (fmisid, ts_utc, parameter): the latest load wins.

    Rows from one file share loaded_at and source_sha256, so duplicates within a file are
    ordered by value too (non-null first), which keeps the choice deterministic.
    """
    latest_first = Window.partitionBy("fmisid", "ts_utc", "parameter").orderBy(
        F.desc("loaded_at"), F.desc("source_sha256"), F.col("value").desc_nulls_last()
    )
    return (
        bronze.withColumn("_rank", F.row_number().over(latest_first))
        .where(F.col("_rank") == 1)
        .drop("_rank")
    )


def pivot_wide(bronze: DataFrame) -> DataFrame:
    """Long (parameter, value) rows -> one row per station-hour with a column per measure.

    The parameter list is given explicitly, so Spark doesn't scan for distinct values and a
    parameter missing from the data still gets its (all-null) column.
    """
    wide = (
        bronze.groupBy("fmisid", "ts_utc", "year", "month")
        .pivot("parameter", [m.parameter for m in MEASURES])
        .agg(F.first("value"))
    )
    return wide.select(
        "fmisid",
        "ts_utc",
        *(F.col(m.parameter).cast(m.type).alias(m.column) for m in MEASURES),
        "year",
        "month",
    )


def with_stations(wide: DataFrame, stations: DataFrame) -> DataFrame:
    dim = stations.select(
        "fmisid",
        F.col("name").alias("station_name"),
        "latitude",
        "longitude",
        "region",
        "wmo",
        F.lit(True).alias("in_station_list"),
    )
    joined = wide.join(F.broadcast(dim), "fmisid", "left")
    return joined.withColumn("in_station_list", F.coalesce("in_station_list", F.lit(False)))


def _row_hash() -> Column:
    # to_json keeps each value under its column name; hashing the columns directly would
    # skip nulls and could not tell (null, 1) from (1, null). Timestamps are written in
    # UTC, so the hash doesn't change with the session time zone.
    return F.xxhash64(F.to_json(F.struct(*HASHED_COLUMNS), {"timeZone": "UTC"}))


def silver_frame(
    bronze: DataFrame, stations: DataFrame, context: DataFrame | None = None
) -> DataFrame:
    """Silver rows, in SILVER_SCHEMA order, from bronze rows and the station list.

    context: earlier silver rows for the gap and stuck checks (not returned).
    """
    rows = with_stations(pivot_wide(deduplicate(on_the_hour(bronze))), stations)
    rows = rows.select(*BASE_COLUMNS, "year", "month")
    if context is not None:
        context = context.select(*BASE_COLUMNS, "year", "month")
    rows = quality.add_flags(rows, context)
    return rows.withColumn("row_hash", _row_hash()).select(
        *HASHED_COLUMNS,
        "row_hash",
        F.current_timestamp().alias("updated_at"),
        "year",
        "month",
    )


def ensure_table(spark: SparkSession, target: str) -> None:
    from delta.tables import DeltaTable

    builder = DeltaTable.createIfNotExists(spark)
    builder = builder.location(location(target)) if _is_path(target) else builder.tableName(target)
    builder.addColumns(SILVER_SCHEMA).partitionedBy(*PARTITION_COLUMNS).execute()


def month_changes(source: DataFrame, current: DataFrame) -> DataFrame:
    """What MERGE has to apply to turn current (one month of silver) into source.

    Rows of source that are new or whose row_hash differs, plus the keys of current that
    are no longer in source, with ``_delete`` set. One full outer join on the keys.
    """
    keys = ["fmisid", "ts_utc"]
    joined = source.join(
        current.select(*keys, F.col("row_hash").alias("_current_hash")), keys, "full_outer"
    )
    changed = (
        F.col("_current_hash").isNull()
        | F.col("row_hash").isNull()
        | (F.col("row_hash") != F.col("_current_hash"))
    )
    return joined.where(changed).select(
        *source.columns, F.col("row_hash").isNull().alias("_delete")
    )


class MergeResult(NamedTuple):
    inserted: int
    updated: int
    deleted: int


def merge_month(
    spark: SparkSession,
    bronze: DataFrame,
    stations: DataFrame,
    target: str,
    month: observations.Month,
) -> MergeResult:
    """MERGE one month of bronze into silver. Other months are not touched."""
    from delta.tables import DeltaTable

    in_month = f"year = {month.year} AND month = {month.month}"
    bronze_month = bronze.where(in_month)
    # Without this, merging a month with no hourly rows in bronze would delete it from
    # silver. Checked before ensure_table, so a failed call creates nothing.
    if on_the_hour(bronze_month).isEmpty():
        raise ValueError(f"{month} has no hourly rows in bronze")
    _check_unique_stations(stations)

    ensure_table(spark, target)
    table = (
        DeltaTable.forPath(spark, location(target))
        if _is_path(target)
        else DeltaTable.forName(spark, target)
    )
    previous = _previous(month)
    context = read_table(spark, target).where(
        f"year = {previous.year} AND month = {previous.month}"
    )
    source = silver_frame(bronze_month, stations, context)
    current = read_table(spark, target).where(in_month)
    if current.isEmpty():
        # A month not in silver yet (every month of a first load): insert all of it, without
        # computing changes first.
        changes = source.withColumn("_delete", F.lit(False))
    else:
        changes = month_changes(source, current)
        if changes.isEmpty():
            return MergeResult(0, 0, 0)

    columns = {c: f"s.{c}" for c in SILVER_SCHEMA.fieldNames()}
    (
        table.alias("t")
        .merge(
            changes.alias("s"),
            # The partition predicate on t lets Delta prune to this month's files.
            f"t.year = {month.year} AND t.month = {month.month} "
            "AND t.fmisid = s.fmisid AND t.ts_utc = s.ts_utc",
        )
        .whenMatchedDelete(condition="s._delete")
        .whenMatchedUpdate(condition="NOT s._delete", set=columns)
        .whenNotMatchedInsert(condition="NOT s._delete", values=columns)
        .execute()
    )
    # The latest MERGE, not simply the latest commit: on Databricks, auto compaction can
    # commit an OPTIMIZE right after it.
    metrics = (
        table.history(10).where(F.col("operation") == "MERGE").select("operationMetrics").first()[0]
    )
    return MergeResult(
        inserted=int(metrics.get("numTargetRowsInserted", 0)),
        updated=int(metrics.get("numTargetRowsUpdated", 0)),
        deleted=int(metrics.get("numTargetRowsDeleted", 0)),
    )


def _previous(month: observations.Month) -> observations.Month:
    if month.month == 1:
        return observations.Month(month.year - 1, 12)
    return observations.Month(month.year, month.month - 1)


def _check_unique_stations(stations: DataFrame) -> None:
    duplicates = stations.groupBy("fmisid").count().where(F.col("count") > 1)
    if not duplicates.isEmpty():
        ids = [r.fmisid for r in duplicates.limit(10).collect()]
        raise ValueError(f"the station list has duplicate fmisids: {ids}")


def bronze_months(bronze: DataFrame) -> list[observations.Month]:
    rows = bronze.select("year", "month").distinct().collect()
    return sorted(observations.Month(r.year, r.month) for r in rows)


SOURCES_SCHEMA = StructType(
    [
        StructField("year", IntegerType(), nullable=False),
        StructField("month", IntegerType(), nullable=False),
        StructField("bronze_sha256", StringType(), nullable=False),
        StructField("stations_sha256", StringType(), nullable=False),
        StructField("merged_at", TimestampType(), nullable=False),
    ]
)


def sources_target(target: str) -> str:
    """Where the per-month input checksums are kept: ``<target>_sources``."""
    return f"{target.rstrip('/')}_sources"


class Inputs(NamedTuple):
    bronze_sha256: str  # the month's bronze source checksums, sorted and joined
    stations_sha256: str


def stations_checksum(stations: DataFrame) -> str:
    """SHA-256 of the station list's rows, independent of their order."""
    rows = sorted(json.dumps(r.asDict(), sort_keys=True, default=str) for r in stations.collect())
    return hashlib.sha256("\n".join(rows).encode()).hexdigest()


def bronze_checksums(bronze: DataFrame) -> dict[observations.Month, str]:
    rows = (
        bronze.groupBy("year", "month")
        .agg(F.array_join(F.array_sort(F.collect_set("source_sha256")), ",").alias("shas"))
        .collect()
    )
    return {observations.Month(r.year, r.month): r.shas for r in rows}


def read_sources(spark: SparkSession, target: str) -> dict[observations.Month, Inputs]:
    """The recorded inputs per month (empty if nothing was recorded yet)."""
    from delta.tables import DeltaTable

    sources = sources_target(target)
    exists = (
        DeltaTable.isDeltaTable(spark, location(sources))
        if _is_path(sources)
        else spark.catalog.tableExists(sources)
    )
    if not exists:
        return {}
    return {
        observations.Month(r.year, r.month): Inputs(r.bronze_sha256, r.stations_sha256)
        for r in read_table(spark, sources).collect()
    }


def record_sources(
    spark: SparkSession, target: str, done: dict[observations.Month, Inputs]
) -> None:
    """Record the inputs each month in done was merged from."""
    from delta.tables import DeltaTable

    sources = sources_target(target)
    builder = DeltaTable.createIfNotExists(spark)
    builder = (
        builder.location(location(sources)) if _is_path(sources) else builder.tableName(sources)
    )
    builder.addColumns(SOURCES_SCHEMA).execute()
    table = (
        DeltaTable.forPath(spark, location(sources))
        if _is_path(sources)
        else DeltaTable.forName(spark, sources)
    )
    updates = spark.createDataFrame(
        [(m.year, m.month, i.bronze_sha256, i.stations_sha256) for m, i in done.items()],
        "year int, month int, bronze_sha256 string, stations_sha256 string",
    ).withColumn("merged_at", F.current_timestamp())
    (
        table.alias("t")
        .merge(updates.alias("s"), "t.year = s.year AND t.month = s.month")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def changed_months(
    current: dict[observations.Month, Inputs], recorded: dict[observations.Month, Inputs]
) -> list[observations.Month]:
    """Months whose inputs differ from the recorded ones, and the month after each."""
    changed = {m for m, inputs in current.items() if recorded.get(m) != inputs}
    following = {m.next() for m in changed} & current.keys()
    return sorted(changed | following)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bronze", default="data/delta/bronze", help="Delta path or table")
    parser.add_argument(
        "--stations", default="data/raw/stations/network-121.csv", help="station list CSV"
    )
    parser.add_argument("--target", default="data/delta/silver", help="Delta path or table")
    parser.add_argument(
        "--months",
        default="changed",
        help="'changed' (default: months whose inputs changed, and the month after each), "
        "'all', YYYY-MM or YYYY-MM:YYYY-MM",
    )
    args = parser.parse_args(argv)

    from fmi_lakehouse.spark import get_spark

    spark = get_spark("fmi-silver")
    bronze = read_table(spark, args.bronze)
    stations = read_stations(spark, args.stations)
    stations_sha = stations_checksum(stations)
    current = {m: Inputs(sha, stations_sha) for m, sha in bronze_checksums(bronze).items()}
    if args.months in (None, "", "changed"):
        months = changed_months(current, read_sources(spark, args.target))
        print(f"{len(months)} of {len(current)} months to merge", flush=True)
    elif args.months == "all":
        months = sorted(current)
    else:
        months = observations.month_range(args.months)
    for month in months:
        result = merge_month(spark, bronze, stations, args.target, month)
        # Recorded after each month, so an interrupted run resumes where it stopped.
        record_sources(spark, args.target, {month: current[month]})
        print(
            f"{month}: {result.inserted} inserted, {result.updated} updated, "
            f"{result.deleted} deleted",
            flush=True,
        )


if __name__ == "__main__":
    main()
