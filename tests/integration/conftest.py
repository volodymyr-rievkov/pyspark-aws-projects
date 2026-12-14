from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.spark_session import create_spark_session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = create_spark_session(
        "tests",
        master="local[1]",
        config={
            "spark.ui.enabled": "false",
            "spark.python.use.daemon": "false",
            "spark.default.parallelism": "1",
        },
    )
    yield session
    session.stop()
