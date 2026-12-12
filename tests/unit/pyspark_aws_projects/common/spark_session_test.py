import os
import sys

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.common import spark_session
from pyspark_aws_projects.common.spark_session import DEFAULT_MASTER, create_spark_session, use_current_python


def test_use_current_python_overwrites_existing_value() -> None:
    environ = {"PYSPARK_PYTHON": "/some/other/python"}

    use_current_python(environ)

    assert environ["PYSPARK_PYTHON"] == sys.executable


def test_use_current_python_sets_missing_value() -> None:
    environ: dict[str, str] = {}

    use_current_python(environ)

    assert environ["PYSPARK_PYTHON"] == sys.executable


def test_create_spark_session_wires_name_master_and_config(mocker: MockerFixture) -> None:
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    builder = spark_cls.builder
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    result = create_spark_session("my-app", master="local[2]", config={"a": "1", "b": "2"})

    builder.appName.assert_called_once_with("my-app")
    builder.master.assert_called_once_with("local[2]")
    assert [c.args for c in builder.config.call_args_list] == [("a", "1"), ("b", "2")]
    assert result is builder.getOrCreate.return_value


def test_create_spark_session_defaults_to_default_master_and_no_config(mocker: MockerFixture) -> None:
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    builder = spark_cls.builder
    builder.appName.return_value = builder
    builder.master.return_value = builder

    create_spark_session("my-app")

    builder.master.assert_called_once_with(DEFAULT_MASTER)
    builder.config.assert_not_called()


def test_create_spark_session_points_workers_at_current_python(
    mocker: MockerFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    mocker.patch.object(spark_session, "SparkSession")
    monkeypatch.setenv("PYSPARK_PYTHON", "/some/other/python")

    create_spark_session("my-app")

    assert os.environ["PYSPARK_PYTHON"] == sys.executable
