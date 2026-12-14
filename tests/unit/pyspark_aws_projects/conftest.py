from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture


@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for a DataFrame."""
    return cast("MagicMock", mocker.MagicMock(name="frame"))


@pytest.fixture
def spark_mock(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for the SparkSession."""
    return cast("MagicMock", mocker.MagicMock(name="spark"))
