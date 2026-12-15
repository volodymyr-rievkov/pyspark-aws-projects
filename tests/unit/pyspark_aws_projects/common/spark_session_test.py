import os
import sys
from unittest.mock import MagicMock

import pytest
from pyspark.errors import PySparkRuntimeError
from pytest_mock import MockerFixture

from pyspark_aws_projects.common import spark_session
from pyspark_aws_projects.common.spark_session import (
    DEFAULT_MASTER,
    GATEWAY_EXITED,
    LOG_CONFIG,
    LOG_LEVEL,
    PACKAGES_KEY,
    RETRY_DELAY_SECONDS,
    START_ATTEMPTS,
    create_spark_session,
    use_current_python,
)

CONSOLE_PROGRESS_KEY = "spark.ui.showConsoleProgress"
LOG_CONFIG_OPTION = ("spark.driver.extraJavaOptions", f"-Dlog4j2.configurationFile={LOG_CONFIG.as_uri()}")
SHUTDOWN_LOGGER = "org.apache.spark.util.ShutdownHookManager"


def _properties(text: str) -> dict[str, str]:
    pairs = (line.split("=", 1) for line in text.splitlines() if "=" in line and not line.startswith("#"))
    return {key.strip(): value.strip() for key, value in pairs}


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
    assert [c.args for c in builder.config.call_args_list] == [
        (CONSOLE_PROGRESS_KEY, "false"),
        LOG_CONFIG_OPTION,
        ("a", "1"),
        ("b", "2"),
    ]
    assert result is builder.getOrCreate.return_value


def test_create_spark_session_defaults_to_default_master_and_quiet_config_only(mocker: MockerFixture) -> None:
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    builder = spark_cls.builder
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    create_spark_session("my-app")

    builder.master.assert_called_once_with(DEFAULT_MASTER)
    assert [c.args for c in builder.config.call_args_list] == [(CONSOLE_PROGRESS_KEY, "false"), LOG_CONFIG_OPTION]


def test_create_spark_session_points_workers_at_current_python(
    mocker: MockerFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    mocker.patch.object(spark_session, "SparkSession")
    monkeypatch.setenv("PYSPARK_PYTHON", "/some/other/python")

    create_spark_session("my-app")

    assert os.environ["PYSPARK_PYTHON"] == sys.executable


def test_create_spark_session_lets_caller_config_override_quiet_defaults(mocker: MockerFixture) -> None:
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    builder = spark_cls.builder
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    create_spark_session("my-app", config={CONSOLE_PROGRESS_KEY: "true"})

    assert [c.args for c in builder.config.call_args_list] == [(CONSOLE_PROGRESS_KEY, "true"), LOG_CONFIG_OPTION]


def test_create_spark_session_raises_log_level_to_error_only(mocker: MockerFixture) -> None:
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    builder = spark_cls.builder
    builder.appName.return_value = builder
    builder.master.return_value = builder
    builder.config.return_value = builder

    create_spark_session("my-app")

    assert LOG_LEVEL == "ERROR"
    builder.getOrCreate.return_value.sparkContext.setLogLevel.assert_called_once_with(LOG_LEVEL)


def test_log_config_silences_the_shutdown_logger_and_keeps_root_at_warn() -> None:
    properties = _properties(LOG_CONFIG.read_text(encoding="utf-8"))

    assert properties["rootLogger.level"] == "warn"
    assert properties["logger.shutdown.name"] == SHUTDOWN_LOGGER
    assert properties["logger.shutdown.level"] == "off"


def _gateway_error(condition: str = GATEWAY_EXITED) -> PySparkRuntimeError:
    return PySparkRuntimeError(errorClass=condition, messageParameters={})


def test_create_spark_session_retries_a_package_start_that_failed(builder: MagicMock, sleep: MagicMock) -> None:
    session = MagicMock(name="session")
    builder.getOrCreate.side_effect = [_gateway_error(), session]

    result = create_spark_session("my-app", config={PACKAGES_KEY: "g:a:1"})

    assert result is session
    assert builder.getOrCreate.call_count == 2
    sleep.assert_called_once_with(RETRY_DELAY_SECONDS)


def test_create_spark_session_gives_up_after_the_last_attempt(builder: MagicMock, sleep: MagicMock) -> None:
    errors = [_gateway_error() for _ in range(START_ATTEMPTS)]
    builder.getOrCreate.side_effect = errors

    with pytest.raises(PySparkRuntimeError) as raised:
        create_spark_session("my-app", config={PACKAGES_KEY: "g:a:1"})

    assert raised.value is errors[-1]
    assert builder.getOrCreate.call_count == START_ATTEMPTS
    assert sleep.call_count == START_ATTEMPTS - 1


@pytest.mark.parametrize(
    ("config", "condition"),
    [
        pytest.param({}, GATEWAY_EXITED, id="no-packages"),
        pytest.param({PACKAGES_KEY: "g:a:1"}, "CONTEXT_ONLY_VALID_ON_DRIVER", id="other-error"),
    ],
)
def test_create_spark_session_does_not_retry(
    builder: MagicMock, sleep: MagicMock, config: dict[str, str], condition: str
) -> None:
    builder.getOrCreate.side_effect = _gateway_error(condition)

    with pytest.raises(PySparkRuntimeError):
        create_spark_session("my-app", config=config)

    builder.getOrCreate.assert_called_once_with()
    sleep.assert_not_called()
