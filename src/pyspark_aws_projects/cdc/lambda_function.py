"""Lambda handler: start the Glue job for each S3 object of the event (specs/cdc/SPEC.md section 3.2)."""

import json
import os
from collections.abc import Mapping
from typing import Any
from urllib.parse import unquote_plus

import boto3

JOB_NAME_ENV = "CDC_GLUE_JOB_NAME"
DEFAULT_JOB_NAME = "cdc-merge"
KEY_ARG = "--s3_target_path_key"
BUCKET_ARG = "--s3_target_path_bucket"


def job_arguments(event: Mapping[str, Any]) -> list[dict[str, str]]:
    """Glue job arguments for each record of an S3 event; the keys are URL-decoded."""
    records = event.get("Records")
    if not records:
        raise ValueError("not an S3 event: no Records")  # noqa: TRY003
    return [
        {KEY_ARG: unquote_plus(record["s3"]["object"]["key"]), BUCKET_ARG: record["s3"]["bucket"]["name"]}
        for record in records
    ]


def lambda_handler(event: Mapping[str, Any], context: object) -> dict[str, Any]:  # noqa: ARG001
    """Start one Glue job run per record and return the run ids."""
    glue = boto3.client("glue")
    name = os.environ.get(JOB_NAME_ENV) or DEFAULT_JOB_NAME
    ids = [glue.start_job_run(JobName=name, Arguments=arguments)["JobRunId"] for arguments in job_arguments(event)]
    return {"statusCode": 200, "body": json.dumps({"job_run_ids": ids})}
