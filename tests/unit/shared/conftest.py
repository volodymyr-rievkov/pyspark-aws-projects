from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from tests.shared import spark_startup


@pytest.fixture
def sleep(mocker: MockerFixture) -> MagicMock:
    """Patch the retry wait of spark_startup, so no test really sleeps."""
    return cast("MagicMock", mocker.patch.object(spark_startup, "sleep"))
