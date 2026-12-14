from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.employee_df import analysis


@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for the employees DataFrame."""
    return cast("MagicMock", mocker.MagicMock(name="employees"))


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by analysis, which needs no Spark."""
    return cast("MagicMock", mocker.patch.object(analysis, "sf"))
