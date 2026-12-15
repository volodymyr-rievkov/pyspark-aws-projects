from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.common import spark_session, words


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by words, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(words, "sf"))


@pytest.fixture
def builder(mocker: MockerFixture) -> MagicMock:
    """Patch SparkSession in spark_session and return its chainable builder."""
    spark_cls = mocker.patch.object(spark_session, "SparkSession")
    chain = cast("MagicMock", spark_cls.builder)
    chain.appName.return_value = chain
    chain.master.return_value = chain
    chain.config.return_value = chain
    return chain


@pytest.fixture
def sleep(mocker: MockerFixture) -> MagicMock:
    """Patch the retry wait of spark_session, so no test really sleeps."""
    return cast("MagicMock", mocker.patch.object(spark_session, "sleep"))
