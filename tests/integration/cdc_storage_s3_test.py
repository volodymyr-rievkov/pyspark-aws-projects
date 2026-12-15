from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from botocore.exceptions import ClientError

from pyspark_aws_projects.cdc.settings import CdcSettings
from pyspark_aws_projects.cdc.storage import (
    download_file,
    download_snapshot,
    ensure_bucket,
    list_snapshots,
    object_exists,
    upload_snapshot,
    upload_text,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

KEY = "ahmad_schema/Persons/LOAD00000001.csv"
TEXT = "7,Rosa Huff,Phoenix\n"


def test_ensure_bucket_creates_a_missing_bucket_and_is_idempotent(s3: "S3Client", buckets: CdcSettings) -> None:
    ensure_bucket(s3, buckets.final_bucket)
    ensure_bucket(s3, buckets.final_bucket)

    s3.head_bucket(Bucket=buckets.final_bucket)


def test_ensure_bucket_leaves_the_objects_of_an_existing_bucket(s3: "S3Client", buckets: CdcSettings) -> None:
    upload_text(s3, buckets.temp_bucket, KEY, TEXT)

    ensure_bucket(s3, buckets.temp_bucket)

    assert object_exists(s3, buckets.temp_bucket, KEY)


def test_object_exists_distinguishes_present_and_missing_objects(s3: "S3Client", buckets: CdcSettings) -> None:
    upload_text(s3, buckets.temp_bucket, KEY, TEXT)

    assert object_exists(s3, buckets.temp_bucket, KEY)
    assert not object_exists(s3, buckets.temp_bucket, "missing.csv")
    assert not object_exists(s3, buckets.final_bucket, KEY)


def test_text_round_trips_through_upload_and_download(s3: "S3Client", buckets: CdcSettings, tmp_path: Path) -> None:
    target = tmp_path / "nested" / "load.csv"
    upload_text(s3, buckets.temp_bucket, KEY, TEXT)

    download_file(s3, buckets.temp_bucket, KEY, target)

    assert target.read_text(encoding="utf-8") == TEXT


def test_download_file_of_a_missing_key_raises(s3: "S3Client", buckets: CdcSettings, tmp_path: Path) -> None:
    with pytest.raises(ClientError):
        download_file(s3, buckets.temp_bucket, "missing.csv", tmp_path / "x.csv")


def test_list_snapshots_is_empty_for_an_empty_bucket(s3: "S3Client", buckets: CdcSettings) -> None:
    assert list_snapshots(s3, buckets.temp_bucket) == []


def test_list_snapshots_is_empty_for_a_missing_bucket(s3: "S3Client", buckets: CdcSettings) -> None:
    assert list_snapshots(s3, buckets.final_bucket) == []


def test_list_snapshots_returns_exactly_the_folder_prefixes(s3: "S3Client", buckets: CdcSettings) -> None:
    for key in ("snapshots/0001-a/part-0.csv", "snapshots/0001-a/part-1.csv", "snapshots/0002-b/part-0.csv", "other/x"):
        upload_text(s3, buckets.temp_bucket, key, TEXT)

    assert list_snapshots(s3, buckets.temp_bucket) == ["snapshots/0001-a/", "snapshots/0002-b/"]


def test_a_snapshot_round_trips_only_its_part_files(s3: "S3Client", buckets: CdcSettings, tmp_path: Path) -> None:
    source, target = tmp_path / "source", tmp_path / "target"
    source.mkdir()
    (source / "part-0.csv").write_text(TEXT, encoding="utf-8")
    (source / "_SUCCESS").write_text("", encoding="utf-8")
    (source / ".part-0.csv.crc").write_text("crc", encoding="utf-8")

    upload_snapshot(s3, source, buckets.temp_bucket, "snapshots/0001-a/")
    download_snapshot(s3, buckets.temp_bucket, "snapshots/0001-a/", target)

    assert [path.name for path in target.iterdir()] == ["part-0.csv"]
    assert (target / "part-0.csv").read_text(encoding="utf-8") == TEXT
