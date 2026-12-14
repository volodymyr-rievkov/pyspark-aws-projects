import os
import sys
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.employee_df.schema import HEADER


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


@pytest.fixture
def employee_csv(tmp_path: Path) -> Callable[[Sequence[str]], Path]:
    """Write HEADER plus the given lines to a CSV in tmp_path and return its path."""

    def write(lines: Sequence[str]) -> Path:
        path = tmp_path / "employees.csv"
        path.write_text("\n".join([HEADER, *lines]) + "\n", encoding="utf-8")
        return path

    return write


@pytest.fixture
def local_writes() -> None:
    """Skip on Windows when HADOOP_HOME is unset: Spark can't write files there without winutils."""
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        pytest.skip("HADOOP_HOME is not set; Spark cannot write files on Windows without winutils")
