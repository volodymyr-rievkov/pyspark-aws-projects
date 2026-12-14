from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.streaming import __main__ as cli
from pyspark_aws_projects.streaming import stream
from tests.shared.constants import STREAMING_SAMPLE_REPORT


@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for the word count DataFrame."""
    return cast("MagicMock", mocker.MagicMock(name="counts"))


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by stream, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(stream, "sf"))


@pytest.fixture
def spark_mock(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for the SparkSession."""
    return cast("MagicMock", mocker.MagicMock(name="spark"))


@pytest.fixture
def spark_mocks(mocker: MockerFixture) -> SimpleNamespace:
    """Patch Spark and the streaming steps the CLI calls; count_once returns the sample report."""
    mocks = SimpleNamespace(
        create=mocker.patch.object(cli, "create_spark_session"),
        read=mocker.patch.object(cli, "read_lines"),
        count_words=mocker.patch.object(cli, "count_words"),
        count_once=mocker.patch.object(cli, "count_once"),
        watch=mocker.patch.object(cli, "watch"),
    )
    mocks.count_once.return_value = STREAMING_SAMPLE_REPORT
    return mocks
