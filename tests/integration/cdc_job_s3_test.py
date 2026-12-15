from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pyspark_aws_projects.cdc.job import run_job
from pyspark_aws_projects.cdc.storage import list_snapshots, upload_text
from tests.shared.constants import CDC_SAMPLE_CHANGES_CSV, CDC_SAMPLE_LOAD_CSV, CDC_SAMPLE_RUN, CDC_SAMPLE_SNAPSHOT_CSV
from tests.shared.factories.cdc import RunSummaryFactory

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from pyspark.sql import SparkSession

    from pyspark_aws_projects.cdc.models import RunSummary
    from pyspark_aws_projects.cdc.settings import CdcSettings

LOAD_KEY = "ahmad_schema/Persons/LOAD00000001.csv"
CHANGES_KEY = "ahmad_schema/Persons/20260101-000000000.csv"
LOAD_SNAPSHOT = "snapshots/0001-LOAD00000001/"
CHANGES_SNAPSHOT = "snapshots/0002-20260101-000000000/"
LOAD_SNAPSHOT_CSV = "id,full_name,city\n" + CDC_SAMPLE_LOAD_CSV


def _process(spark: "SparkSession", s3: "S3Client", buckets: "CdcSettings", key: str, workdir: Path) -> "RunSummary":
    return run_job(spark, s3, buckets.final_bucket, buckets.temp_bucket, key, workdir)


def _snapshot_csv(s3: "S3Client", bucket: str, prefix: str) -> str:
    """The text of the single part file under a snapshot prefix (Spark writes CRLF on Windows)."""
    keys = [item["Key"] for item in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])]
    assert len(keys) == 1
    return s3.get_object(Bucket=bucket, Key=keys[0])["Body"].read().decode().replace("\r\n", "\n")


def _put(s3: "S3Client", buckets: "CdcSettings", key: str, text: str) -> None:
    upload_text(s3, buckets.temp_bucket, key, text)


def test_full_load_then_changes_reproduce_the_sample_run(
    spark: "SparkSession", s3: "S3Client", buckets: "CdcSettings", tmp_path: Path
) -> None:
    _put(s3, buckets, LOAD_KEY, CDC_SAMPLE_LOAD_CSV)
    _put(s3, buckets, CHANGES_KEY, CDC_SAMPLE_CHANGES_CSV)

    loaded = _process(spark, s3, buckets, LOAD_KEY, tmp_path / "first")

    assert loaded == RunSummaryFactory.build(
        source=f"s3://{buckets.temp_bucket}/{LOAD_KEY}",
        snapshot=f"s3://{buckets.final_bucket}/{LOAD_SNAPSHOT}",
        rows=4,
        changes=None,
        previous_rows=None,
    )
    assert _snapshot_csv(s3, buckets.final_bucket, LOAD_SNAPSHOT) == LOAD_SNAPSHOT_CSV

    merged = _process(spark, s3, buckets, CHANGES_KEY, tmp_path / "second")

    assert merged == replace(
        CDC_SAMPLE_RUN,
        source=f"s3://{buckets.temp_bucket}/{CHANGES_KEY}",
        snapshot=f"s3://{buckets.final_bucket}/{CHANGES_SNAPSHOT}",
    )
    assert _snapshot_csv(s3, buckets.final_bucket, CHANGES_SNAPSHOT) == CDC_SAMPLE_SNAPSHOT_CSV
    assert _snapshot_csv(s3, buckets.final_bucket, LOAD_SNAPSHOT) == LOAD_SNAPSHOT_CSV


def test_change_file_first_fails_and_creates_no_snapshot(
    spark: "SparkSession", s3: "S3Client", buckets: "CdcSettings", tmp_path: Path
) -> None:
    _put(s3, buckets, CHANGES_KEY, CDC_SAMPLE_CHANGES_CSV)

    with pytest.raises(ValueError, match="no snapshot in"):
        _process(spark, s3, buckets, CHANGES_KEY, tmp_path)

    assert buckets.final_bucket not in [bucket["Name"] for bucket in s3.list_buckets()["Buckets"]]


@pytest.mark.parametrize(
    "invalid",
    [
        (CHANGES_KEY, "X,7,Rosa Huff,Phoenix\n", "unknown change operations in .*: X"),
        (CHANGES_KEY, "U,,Rosa Huff,Phoenix\n", "1 rows without an id in .*"),
        ("ahmad_schema/Persons/LOAD00000002.csv", ",Rosa Huff,Phoenix\n", "1 rows without an id in .*"),
    ],
)
def test_invalid_input_fails_and_leaves_the_snapshots_alone(
    spark: "SparkSession", s3: "S3Client", buckets: "CdcSettings", tmp_path: Path, invalid: tuple[str, str, str]
) -> None:
    key, text, message = invalid
    _put(s3, buckets, LOAD_KEY, CDC_SAMPLE_LOAD_CSV)
    _process(spark, s3, buckets, LOAD_KEY, tmp_path / "first")
    _put(s3, buckets, key, text)

    with pytest.raises(ValueError, match=message):
        _process(spark, s3, buckets, key, tmp_path / "second")

    assert list_snapshots(s3, buckets.final_bucket) == [LOAD_SNAPSHOT]


def test_empty_change_file_keeps_the_rows(
    spark: "SparkSession", s3: "S3Client", buckets: "CdcSettings", tmp_path: Path
) -> None:
    _put(s3, buckets, LOAD_KEY, CDC_SAMPLE_LOAD_CSV)
    _put(s3, buckets, CHANGES_KEY, "")
    _process(spark, s3, buckets, LOAD_KEY, tmp_path / "first")

    summary = _process(spark, s3, buckets, CHANGES_KEY, tmp_path / "second")

    assert (summary.rows, summary.previous_rows) == (4, 4)
    assert _snapshot_csv(s3, buckets.final_bucket, CHANGES_SNAPSHOT) == LOAD_SNAPSHOT_CSV
