from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from fmi_lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = get_spark("fmi-weather-lakehouse-tests", local_threads="2")
    yield session
    session.stop()
