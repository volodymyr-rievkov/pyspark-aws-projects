from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.common import words


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by words, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(words, "sf"))
