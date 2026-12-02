"""Spark session helper shared by local runs, tests and Databricks."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def _on_databricks_or_connect() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ or "SPARK_REMOTE" in os.environ


def get_spark(
    app_name: str = "fmi-weather-lakehouse",
    *,
    local_threads: str = "*",
    conf: dict[str, str] | None = None,
) -> SparkSession:
    """Return the active session, or build a local one with Delta Lake enabled.

    On Databricks (or any Spark Connect client) the platform's session is returned, even
    when no session is active yet on this thread. Locally the Delta extensions are
    configured and the matching Delta JARs are fetched by ``configure_spark_with_delta_pip``.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    if _on_databricks_or_connect():
        return SparkSession.builder.getOrCreate()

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
    for key, value in (conf or {}).items():
        builder = builder.config(key, value)
    return configure_spark_with_delta_pip(builder).getOrCreate()
