import os
import uuid
from typing import TYPE_CHECKING

import pytest
from botocore.exceptions import ClientError

from pyspark_aws_projects.cdc.lambda_function import BUCKET_ARG, JOB_NAME_ENV, KEY_ARG, lambda_handler
from tests.shared.factories.cdc import CdcSettingsFactory, S3EventFactory

if TYPE_CHECKING:
    from mypy_boto3_glue import GlueClient
    from pytest_mock import MockerFixture

KEY = "ahmad_schema/Persons/LOAD00000001.csv"


@pytest.fixture
def job_name(glue: "GlueClient", mocker: "MockerFixture") -> str:
    """A Glue job created in moto and named by the handler's environment variable."""
    name = f"cdc-test-{uuid.uuid4().hex[:8]}"
    glue.create_job(Name=name, Role="arn:aws:iam::123456789012:role/test", Command={"Name": "glueetl"})
    mocker.patch.dict(os.environ, {JOB_NAME_ENV: name})
    return name


def test_handler_starts_a_glue_run_with_the_event_arguments(glue: "GlueClient", job_name: str) -> None:
    bucket = CdcSettingsFactory.build().temp_bucket

    result = lambda_handler(S3EventFactory.build(keys=(KEY,), bucket=bucket), None)

    runs = glue.get_job_runs(JobName=job_name)["JobRuns"]
    assert [run["Arguments"] for run in runs] == [{KEY_ARG: KEY, BUCKET_ARG: bucket}]
    assert runs[0]["Id"] in result["body"]


def test_handler_unknown_job_raises_entity_not_found(glue: "GlueClient", mocker: "MockerFixture") -> None:
    mocker.patch.dict(os.environ, {JOB_NAME_ENV: f"missing-{uuid.uuid4().hex[:8]}"})

    with pytest.raises(ClientError) as excinfo:
        lambda_handler(S3EventFactory.build(), None)

    assert excinfo.value.response["Error"]["Code"] == "EntityNotFoundException"
