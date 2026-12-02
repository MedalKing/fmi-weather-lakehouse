"""Gold: tables built from silver for a specific use. Each is rebuilt in full."""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from fmi_lakehouse.transforms.paths import is_path, location
from fmi_lakehouse.transforms.silver import read_table

if TYPE_CHECKING:
    from delta.tables import DeltaTableBuilder

__all__ = ["conform", "read_table", "station_attributes", "write_table"]


def conform(df: DataFrame, schema: StructType) -> DataFrame:
    """df's columns in schema's order, cast to schema's types."""
    return df.select(*(F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields))


def station_attributes(silver: DataFrame, columns: list[str]) -> DataFrame:
    """One row per fmisid with its station attributes, from its latest hour in silver.

    Silver takes the attributes from the station list at load time, so a station renamed
    or moved between monthly loads has several versions; a plain distinct() would then
    duplicate every row joined to it. The aggregation keeps the attributes as grouping
    keys and only takes max(ts_utc): aggregating string columns would make Spark fall back
    to a sort-based aggregation, which ran out of memory on the full dataset with the
    default 1 GB heap.
    """
    latest_first = Window.partitionBy("fmisid").orderBy(F.desc("_latest"))
    return (
        silver.groupBy("fmisid", *columns)
        .agg(F.max("ts_utc").alias("_latest"))
        .withColumn("_rank", F.row_number().over(latest_first))
        .where(F.col("_rank") == 1)
        .drop("_latest", "_rank")
    )


def write_table(df: DataFrame, target: str, schema: StructType, partition_by: list[str]) -> None:
    """Replace target's contents (a Delta path or table name) with df, cast to schema.

    The table is created with schema, including its NOT NULL columns, which Delta then
    enforces on every write; a table with another schema (from an older version of the
    code) is replaced. The table keeps its history, so an earlier build can be read back
    with time travel.
    """
    from delta.tables import DeltaTable

    spark = df.sparkSession

    def builder(create: Callable[[SparkSession], DeltaTableBuilder]) -> DeltaTableBuilder:
        b = create(spark)
        b = b.location(location(target)) if is_path(target) else b.tableName(target)
        b = b.addColumns(schema)
        return b.partitionedBy(*partition_by) if partition_by else b

    builder(DeltaTable.createIfNotExists).execute()
    current = read_table(spark, target)
    if current.schema != schema or _partition_columns(spark, target) != partition_by:
        builder(DeltaTable.replace).execute()
    # One task per partition value, so each year is written as one file rather than one
    # per shuffle partition. An unpartitioned (small) table is written as one file;
    # repartition(1) rather than coalesce(1), so the work before it keeps its parallelism.
    data = conform(df, schema)
    data = data.repartition(*partition_by) if partition_by else data.repartition(1)
    out = data.write.format("delta").mode("overwrite")
    if is_path(target):
        out.save(location(target))
    else:
        out.saveAsTable(target)


def _partition_columns(spark: SparkSession, target: str) -> list[str]:
    name = f"delta.`{location(target)}`" if is_path(target) else target
    return list(spark.sql(f"DESCRIBE DETAIL {name}").first().partitionColumns)
