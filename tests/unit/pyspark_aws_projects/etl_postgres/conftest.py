from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.etl_postgres import pipeline


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by pipeline, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(pipeline, "sf"))
