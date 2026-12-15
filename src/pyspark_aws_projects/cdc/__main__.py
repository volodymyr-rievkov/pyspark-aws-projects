import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import boto3

from pyspark_aws_projects.cdc.dms import CHANGES_FILE, LOAD_FILE, TABLE_PREFIX, changes_csv, load_csv, read_dump
from pyspark_aws_projects.cdc.job import run_job
from pyspark_aws_projects.cdc.report import format_run, format_upload
from pyspark_aws_projects.cdc.settings import CdcSettings, load_settings
from pyspark_aws_projects.cdc.snapshots import s3_uri
from pyspark_aws_projects.cdc.storage import ensure_bucket, object_exists, upload_text
from pyspark_aws_projects.common.spark_session import create_spark_session

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

APP_NAME = "cdc"


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog=APP_NAME)
    commands = parser.add_subparsers(dest="command", required=True)
    dms = commands.add_parser("dms", help="replay a SQL dump into the temp bucket as DMS would")
    dms.add_argument("dump", help="SQL dump to replay, e.g. data/cdc/Dump")
    job = commands.add_parser("job", help="merge one uploaded file into a new snapshot (the Glue job)")
    job.add_argument("--s3_target_path_bucket", required=True, help="bucket of the input file")
    job.add_argument("--s3_target_path_key", required=True, help="key of the input file")
    return parser.parse_args(argv)


def run_dms(path: str, settings: CdcSettings, s3: "S3Client") -> int:
    """Upload the full load and the change file of a dump to the temp bucket."""
    if not Path(path).is_file():
        sys.stderr.write(f"error: input file not found: {path}\n")
        return 1
    try:
        contents = read_dump(Path(path).read_text(encoding="utf-8"))
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    ensure_bucket(s3, settings.temp_bucket)
    uploads = (
        (LOAD_FILE, load_csv(contents.load), len(contents.load), "rows"),
        (CHANGES_FILE, changes_csv(contents.changes), len(contents.changes), "changes"),
    )
    for name, text, count, noun in uploads:
        key = TABLE_PREFIX + name
        upload_text(s3, settings.temp_bucket, key, text)
        sys.stdout.write(format_upload(count, noun, s3_uri(settings.temp_bucket, key)))
    return 0


def run_glue_job(bucket: str, key: str, settings: CdcSettings, s3: "S3Client") -> int:
    """Merge one uploaded file into a new snapshot and print the run report."""
    if not object_exists(s3, bucket, key):
        sys.stderr.write(f"error: input not found: {s3_uri(bucket, key)}\n")
        return 1
    spark = create_spark_session(APP_NAME)
    try:
        with TemporaryDirectory(ignore_cleanup_errors=True) as workdir:
            summary = run_job(spark, s3, settings.final_bucket, bucket, key, Path(workdir))
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 1
    finally:
        spark.stop()
    sys.stdout.write(format_run(summary))
    return 0


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int:
    """Run the `dms` or `job` subcommand."""
    args = _parse_args(argv)
    settings = load_settings(os.environ if environ is None else environ)
    s3 = boto3.client("s3")
    if args.command == "dms":
        return run_dms(args.dump, settings, s3)
    return run_glue_job(args.s3_target_path_bucket, args.s3_target_path_key, settings, s3)


if __name__ == "__main__":
    raise SystemExit(main())
