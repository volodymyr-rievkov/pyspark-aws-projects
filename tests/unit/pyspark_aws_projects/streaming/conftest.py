from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.streaming import stream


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
