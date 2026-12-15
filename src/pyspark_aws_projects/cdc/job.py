"""Orchestrate one input file: download, merge on local files, upload a new snapshot (specs/cdc/SPEC.md section 5.9)."""

from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING

from pyspark_aws_projects.cdc.changes import to_op_counts
from pyspark_aws_projects.cdc.merge import (
    CHANGE_SCHEMA,
    PERSON_SCHEMA,
    apply_changes,
    count_missing_ids,
    count_ops,
    read_snapshot,
    read_source,
    write_snapshot,
)
from pyspark_aws_projects.cdc.models import OpCounts, RunSummary
from pyspark_aws_projects.cdc.snapshots import SNAPSHOT_PREFIX, is_full_load, latest_snapshot, next_snapshot, s3_uri
from pyspark_aws_projects.cdc.storage import (
    download_file,
    download_snapshot,
    ensure_bucket,
    list_snapshots,
    upload_snapshot,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from pyspark.sql import DataFrame, SparkSession


def _check_ids(frame: "DataFrame", source: str) -> None:
    """Raise when the input has rows without an id."""
    missing = count_missing_ids(frame)
    if missing:
        raise ValueError(f"{missing} rows without an id in {source}")  # noqa: TRY003


def _full_load(spark: "SparkSession", input_path: Path, source: str) -> "tuple[DataFrame, None, None]":
    """The load file is the new snapshot."""
    frame = read_source(spark, str(input_path), PERSON_SCHEMA)
    _check_ids(frame, source)
    return frame, None, None


def _apply_file(  # noqa: PLR0913, PLR0917
    spark: "SparkSession",
    s3: "S3Client",
    final_bucket: str,
    prefixes: list[str],
    input_path: Path,
    source: str,
    workdir: Path,
) -> "tuple[DataFrame, OpCounts, int]":
    """Apply a change file to the latest snapshot; return the new rows, the op counts and the old row count."""
    latest = latest_snapshot(prefixes)
    if latest is None:
        raise ValueError(f"no snapshot in {s3_uri(final_bucket, SNAPSHOT_PREFIX)} yet; process a LOAD file first")  # noqa: TRY003
    changes = read_source(spark, str(input_path), CHANGE_SCHEMA)
    _check_ids(changes, source)
    counts = to_op_counts(count_ops(changes), source)
    download_snapshot(s3, final_bucket, latest, workdir / "current")
    current = read_snapshot(spark, str(workdir / "current"))
    return apply_changes(current, changes), counts, current.count()


def run_job(  # noqa: PLR0913, PLR0917
    spark: "SparkSession", s3: "S3Client", final_bucket: str, bucket: str, key: str, workdir: Path
) -> RunSummary:
    """Process one input file into a new snapshot of the final bucket."""
    source = s3_uri(bucket, key)
    prefixes = list_snapshots(s3, final_bucket)
    input_path = workdir / "input" / PurePosixPath(key).name
    download_file(s3, bucket, key, input_path)
    if is_full_load(key):
        frame, changes, previous = _full_load(spark, input_path, source)
    else:
        frame, changes, previous = _apply_file(spark, s3, final_bucket, prefixes, input_path, source, workdir)
    target = next_snapshot(prefixes, key)
    write_snapshot(frame, str(workdir / "output"))
    ensure_bucket(s3, final_bucket)
    upload_snapshot(s3, workdir / "output", final_bucket, target)
    return RunSummary(source, s3_uri(final_bucket, target), frame.count(), changes, previous)
