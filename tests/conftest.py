from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from fmi_lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    # Managed tables (the table-name targets) go to a temp dir, not ./spark-warehouse.
    warehouse = str(tmp_path_factory.mktemp("warehouse"))
    session = get_spark(
        "fmi-weather-lakehouse-tests",
        local_threads="2",
        conf={"spark.sql.warehouse.dir": warehouse},
    )
    yield session
    session.stop()
