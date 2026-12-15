from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from botocore.exceptions import ClientError

from pyspark_aws_projects.cdc.snapshots import SNAPSHOT_PREFIX

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

PART_GLOB = "part-*.csv"
NOT_FOUND = ("404", "NoSuchKey", "NoSuchBucket")


def _is_not_found(error: ClientError) -> bool:
    return error.response["Error"]["Code"] in NOT_FOUND


def ensure_bucket(s3: "S3Client", bucket: str) -> None:
    """Create the bucket when it doesn't exist; any other error propagates."""
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as error:
        if not _is_not_found(error):
            raise
        s3.create_bucket(Bucket=bucket)


def object_exists(s3: "S3Client", bucket: str, key: str) -> bool:
    """Whether the key exists; any error other than not-found propagates."""
    try:
        s3.head_object(Bucket=bucket, Key=key)
    except ClientError as error:
        if not _is_not_found(error):
            raise
        return False
    return True


def upload_text(s3: "S3Client", bucket: str, key: str, text: str) -> None:
    """Store the text as a UTF-8 object."""
    s3.put_object(Bucket=bucket, Key=key, Body=text.encode())


def download_file(s3: "S3Client", bucket: str, key: str, target: Path) -> None:
    """Download an object to the target path, creating its folder."""
    target.parent.mkdir(parents=True, exist_ok=True)
    s3.download_file(bucket, key, str(target))


def list_snapshots(s3: "S3Client", bucket: str) -> list[str]:
    """List snapshot folder prefixes of the bucket; a missing bucket has none."""
    try:
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=SNAPSHOT_PREFIX, Delimiter="/")
        return [entry["Prefix"] for page in pages for entry in page.get("CommonPrefixes", [])]
    except ClientError as error:
        if error.response["Error"]["Code"] == "NoSuchBucket":
            return []
        raise


def download_snapshot(s3: "S3Client", bucket: str, prefix: str, folder: Path) -> None:
    """Download every object under the prefix into the folder, named by the last key part."""
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        for entry in page.get("Contents", []):
            download_file(s3, bucket, entry["Key"], folder / PurePosixPath(entry["Key"]).name)


def upload_snapshot(s3: "S3Client", folder: Path, bucket: str, prefix: str) -> None:
    """Upload the part files of a written snapshot folder under the prefix."""
    for path in sorted(folder.glob(PART_GLOB)):
        s3.upload_file(str(path), bucket, prefix + path.name)
