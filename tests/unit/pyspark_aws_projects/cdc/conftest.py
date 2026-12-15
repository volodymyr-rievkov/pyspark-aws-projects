from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.cdc import merge


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by merge, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(merge, "sf"))


@pytest.fixture
def window(mocker: MockerFixture) -> MagicMock:
    """Patch the Window class used by merge."""
    return cast("MagicMock", mocker.patch.object(merge, "Window"))


@pytest.fixture
def s3_mock(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for the boto3 S3 client."""
    return cast("MagicMock", mocker.MagicMock(name="s3"))
