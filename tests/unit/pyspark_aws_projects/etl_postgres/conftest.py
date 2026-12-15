from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.etl_postgres import __main__ as cli
from pyspark_aws_projects.etl_postgres import pipeline
from tests.shared.constants import ETL_SAMPLE_SUMMARY


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by pipeline, so the tests need no Spark."""
    return cast("MagicMock", mocker.patch.object(pipeline, "sf"))


@pytest.fixture
def cli_mocks(mocker: MockerFixture) -> SimpleNamespace:
    """Patch Spark and the pipeline steps the CLI calls; summarize returns the sample summary."""
    mocks = SimpleNamespace(
        create=mocker.patch.object(cli, "create_spark_session"),
        read=mocker.patch.object(cli, "read_lines"),
        count_words=mocker.patch.object(cli, "count_words"),
        save=mocker.patch.object(cli, "save_counts"),
        summarize=mocker.patch.object(cli, "summarize"),
    )
    mocks.summarize.return_value = ETL_SAMPLE_SUMMARY
    return mocks
