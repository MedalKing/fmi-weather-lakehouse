"""Spark session helper shared by local runs, tests and Databricks."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "fmi-weather-lakehouse", *, local_threads: str = "*") -> SparkSession:
    """Return the active session, or build a local one with Delta Lake enabled.

    On Databricks a session already exists and is returned unchanged. Locally the
    Delta extensions are configured and the matching Delta JARs are fetched by
    ``configure_spark_with_delta_pip``.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{local_threads}]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
