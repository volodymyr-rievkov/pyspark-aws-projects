from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.errors import PySparkRuntimeError

from tests.shared.spark_startup import (
    GATEWAY_EXITED,
    PACKAGES_KEY,
    RETRY_DELAY_SECONDS,
    START_ATTEMPTS,
    start_session,
    startup_config,
)

PACKAGES = {PACKAGES_KEY: "g:a:1"}
TIMEZONE = {"spark.sql.session.timeZone": "UTC"}
CONFIGS = {"alpha": PACKAGES, "beta": TIMEZONE}


@pytest.mark.parametrize(
    ("names", "expected"),
    [
        pytest.param(["alpha_x_test.py"], PACKAGES, id="one-project"),
        pytest.param(["alpha_x_test.py", "alpha_y_test.py", "beta_x_test.py"], PACKAGES | TIMEZONE, id="two-projects"),
        pytest.param(["gamma_x_test.py"], {}, id="project-without-config"),
        pytest.param(["alphabet_x_test.py", "x_alpha_test.py"], {}, id="name-only-contains-project"),
        pytest.param([], {}, id="empty-run"),
    ],
)
def test_startup_config_merges_the_configs_of_collected_projects(names: list[str], expected: dict[str, str]) -> None:
    files = [Path("tests", "integration", name) for name in names]

    assert startup_config(files, CONFIGS) == expected


def _start_error(condition: str = GATEWAY_EXITED) -> PySparkRuntimeError:
    return PySparkRuntimeError(errorClass=condition, messageParameters={})


def test_start_session_retries_a_package_start_that_failed(sleep: MagicMock) -> None:
    start = MagicMock(side_effect=[_start_error(), "session"])

    assert start_session(start, PACKAGES) == "session"
    assert start.call_args_list == [((PACKAGES,),)] * 2
    sleep.assert_called_once_with(RETRY_DELAY_SECONDS)


def test_start_session_gives_up_after_the_last_attempt(sleep: MagicMock) -> None:
    errors = [_start_error() for _ in range(START_ATTEMPTS)]
    start = MagicMock(side_effect=errors)

    with pytest.raises(PySparkRuntimeError) as raised:
        start_session(start, PACKAGES)

    assert raised.value is errors[-1]
    assert start.call_count == START_ATTEMPTS
    assert sleep.call_count == START_ATTEMPTS - 1


@pytest.mark.parametrize(
    ("config", "condition"),
    [
        pytest.param(TIMEZONE, GATEWAY_EXITED, id="no-packages"),
        pytest.param(PACKAGES, "CONTEXT_ONLY_VALID_ON_DRIVER", id="other-error"),
    ],
)
def test_start_session_does_not_retry(sleep: MagicMock, config: dict[str, str], condition: str) -> None:
    start = MagicMock(side_effect=_start_error(condition))

    with pytest.raises(PySparkRuntimeError):
        start_session(start, config)

    start.assert_called_once_with(config)
    sleep.assert_not_called()
