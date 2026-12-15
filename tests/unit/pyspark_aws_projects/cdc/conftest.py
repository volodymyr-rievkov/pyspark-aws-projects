from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.cdc import __main__ as cli
from pyspark_aws_projects.cdc import job, merge
from tests.shared.constants import CDC_SAMPLE_RUN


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


@pytest.fixture
def job_mocks(mocker: MockerFixture) -> SimpleNamespace:
    """Patch the storage and merge functions of job; the defaults replay the change-file run of CDC_SAMPLE_RUN."""
    mocks = SimpleNamespace(
        list_snapshots=mocker.patch.object(job, "list_snapshots", return_value=["snapshots/0001-LOAD00000001/"]),
        download_file=mocker.patch.object(job, "download_file"),
        download_snapshot=mocker.patch.object(job, "download_snapshot"),
        upload_snapshot=mocker.patch.object(job, "upload_snapshot"),
        ensure_bucket=mocker.patch.object(job, "ensure_bucket"),
        read_source=mocker.patch.object(job, "read_source"),
        read_snapshot=mocker.patch.object(job, "read_snapshot"),
        apply_changes=mocker.patch.object(job, "apply_changes"),
        count_ops=mocker.patch.object(job, "count_ops", return_value=[("I", 3), ("U", 2), ("D", 1)]),
        count_missing_ids=mocker.patch.object(job, "count_missing_ids", return_value=0),
        write_snapshot=mocker.patch.object(job, "write_snapshot"),
    )
    mocks.read_snapshot.return_value.count.return_value = 4
    mocks.apply_changes.return_value.count.return_value = 6
    return mocks


@pytest.fixture
def cli_mocks(mocker: MockerFixture) -> SimpleNamespace:
    """Patch boto3, Spark and the storage and job calls of the CLI; read_dump stays real."""
    mocks = SimpleNamespace(
        boto3=mocker.patch.object(cli, "boto3"),
        create=mocker.patch.object(cli, "create_spark_session"),
        object_exists=mocker.patch.object(cli, "object_exists", return_value=True),
        run_job=mocker.patch.object(cli, "run_job", return_value=CDC_SAMPLE_RUN),
        ensure_bucket=mocker.patch.object(cli, "ensure_bucket"),
        upload_text=mocker.patch.object(cli, "upload_text"),
    )
    mocks.s3 = mocks.boto3.client.return_value
    return mocks
