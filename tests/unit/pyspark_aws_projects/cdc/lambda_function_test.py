import json
import os
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError
from pytest_mock import MockerFixture

from pyspark_aws_projects.cdc import lambda_function
from pyspark_aws_projects.cdc.lambda_function import (
    BUCKET_ARG,
    DEFAULT_JOB_NAME,
    JOB_NAME_ENV,
    KEY_ARG,
    job_arguments,
    lambda_handler,
)
from tests.shared.factories.cdc import CdcSettingsFactory, S3EventFactory

KEY = "ahmad_schema/Persons/LOAD00000001.csv"


@pytest.fixture
def glue(mocker: MockerFixture) -> MagicMock:
    """The Glue client returned by the patched boto3 of lambda_function."""
    boto3 = mocker.patch.object(lambda_function, "boto3")
    client: MagicMock = boto3.client.return_value
    client.start_job_run.return_value = {"JobRunId": "jr_1"}
    return client


def test_job_arguments_builds_one_entry_per_record() -> None:
    bucket = CdcSettingsFactory.build().temp_bucket
    event = S3EventFactory.build(keys=(KEY, "b/c.csv"))

    assert job_arguments(event) == [
        {KEY_ARG: KEY, BUCKET_ARG: bucket},
        {KEY_ARG: "b/c.csv", BUCKET_ARG: bucket},
    ]


def test_job_arguments_decodes_the_key() -> None:
    event = S3EventFactory.build(keys=("a%2Fb+c.csv",))

    assert job_arguments(event)[0][KEY_ARG] == "a/b c.csv"


@pytest.mark.parametrize("event", [{}, {"Records": []}])
def test_job_arguments_without_records_raises(event: dict[str, list[object]]) -> None:
    with pytest.raises(ValueError, match="not an S3 event: no Records"):
        job_arguments(event)


def test_handler_starts_one_run_with_exact_arguments(glue: MagicMock, mocker: MockerFixture) -> None:
    mocker.patch.dict(os.environ, {JOB_NAME_ENV: "my-job"})
    bucket = CdcSettingsFactory.build().temp_bucket

    result = lambda_handler(S3EventFactory.build(), None)

    glue.start_job_run.assert_called_once_with(JobName="my-job", Arguments={KEY_ARG: KEY, BUCKET_ARG: bucket})
    assert result == {"statusCode": 200, "body": json.dumps({"job_run_ids": ["jr_1"]})}


def test_handler_starts_a_run_per_record(glue: MagicMock) -> None:
    glue.start_job_run.side_effect = [{"JobRunId": "jr_1"}, {"JobRunId": "jr_2"}]

    result = lambda_handler(S3EventFactory.build(keys=(KEY, "x.csv")), None)

    assert glue.start_job_run.call_count == 2
    assert json.loads(result["body"]) == {"job_run_ids": ["jr_1", "jr_2"]}


@pytest.mark.parametrize(
    ("environ", "expected"),
    [({JOB_NAME_ENV: "custom"}, "custom"), ({JOB_NAME_ENV: ""}, DEFAULT_JOB_NAME), ({}, DEFAULT_JOB_NAME)],
)
def test_handler_job_name(glue: MagicMock, mocker: MockerFixture, environ: dict[str, str], expected: str) -> None:
    mocker.patch.dict(os.environ, environ)  # restored after the test
    if JOB_NAME_ENV not in environ:
        os.environ.pop(JOB_NAME_ENV, None)

    lambda_handler(S3EventFactory.build(), None)

    assert glue.start_job_run.call_args.kwargs["JobName"] == expected


def test_handler_propagates_glue_errors(glue: MagicMock) -> None:
    glue.start_job_run.side_effect = ClientError({"Error": {"Code": "EntityNotFoundException"}}, "StartJobRun")

    with pytest.raises(ClientError):
        lambda_handler(S3EventFactory.build(), None)


def test_handler_without_records_raises(glue: MagicMock) -> None:
    with pytest.raises(ValueError, match="no Records"):
        lambda_handler({}, None)
    glue.start_job_run.assert_not_called()
