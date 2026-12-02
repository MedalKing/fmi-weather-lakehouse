"""Gold: tables built from silver for a specific use. Each is rebuilt in full."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from fmi_lakehouse.transforms.silver import _is_path, read_table

__all__ = ["read_table", "write_table"]


def write_table(df: DataFrame, target: str, schema: StructType, partition_by: list[str]) -> None:
    """Replace target (a Delta path or table name) with df, cast to schema.

    The table keeps its history, so an earlier build can be read back with time travel.
    """
    writer = (
        df.select(*(df[f.name].cast(f.dataType).alias(f.name) for f in schema.fields))
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy(*partition_by)
    )
    if _is_path(target):
        writer.save(target)
    else:
        writer.saveAsTable(target)
