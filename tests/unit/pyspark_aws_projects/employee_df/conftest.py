from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.employee_df import analysis


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by analysis, which needs no Spark."""
    return cast("MagicMock", mocker.patch.object(analysis, "sf"))
