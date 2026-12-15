import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from pyspark_aws_projects.cdc.report import format_run
from pyspark_aws_projects.cdc.settings import FINAL_BUCKET_ENV, TEMP_BUCKET_ENV
from tests.shared.constants import CDC_SAMPLE_DUMP, MOTO_ENV
from tests.shared.factories.cdc import RunSummaryFactory
from tests.shared.subprocess_output import clean_stdout

if TYPE_CHECKING:
    from pyspark_aws_projects.cdc.settings import CdcSettings

MODULE = "pyspark_aws_projects.cdc"
TIMEOUT_SECONDS = 300
LOAD_KEY = "ahmad_schema/Persons/LOAD00000001.csv"
CHANGES_KEY = "ahmad_schema/Persons/20260101-000000000.csv"


def _env(buckets: "CdcSettings") -> dict[str, str]:
    return {
        **os.environ,
        **MOTO_ENV,
        TEMP_BUCKET_ENV: buckets.temp_bucket,
        FINAL_BUCKET_ENV: buckets.final_bucket,
    }


def _run_cli(env: Mapping[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
        env=dict(env),
    )


def _job_args(buckets: "CdcSettings", key: str) -> tuple[str, ...]:
    return ("job", "--s3_target_path_bucket", buckets.temp_bucket, "--s3_target_path_key", key)


@pytest.mark.usefixtures("moto")
def test_cli_replays_the_dump_then_loads_and_merges(buckets: "CdcSettings", tmp_path: Path) -> None:
    dump = tmp_path / "Dump"
    dump.write_text(CDC_SAMPLE_DUMP, encoding="utf-8")
    env = _env(buckets)
    uri = f"s3://{buckets.temp_bucket}/"

    replayed = _run_cli(env, "dms", str(dump))

    assert replayed.returncode == 0, replayed.stderr
    assert replayed.stdout == (f"Uploaded 4 rows to {uri}{LOAD_KEY}\nUploaded 6 changes to {uri}{CHANGES_KEY}\n")

    loaded = _run_cli(env, *_job_args(buckets, LOAD_KEY))

    assert loaded.returncode == 0, loaded.stderr
    assert clean_stdout(loaded.stdout) == format_run(
        RunSummaryFactory.build(
            source=f"{uri}{LOAD_KEY}",
            snapshot=f"s3://{buckets.final_bucket}/snapshots/0001-LOAD00000001/",
            rows=4,
            changes=None,
            previous_rows=None,
        )
    )

    merged = _run_cli(env, *_job_args(buckets, CHANGES_KEY))

    assert merged.returncode == 0, merged.stderr
    assert clean_stdout(merged.stdout) == format_run(
        RunSummaryFactory.build(
            source=f"{uri}{CHANGES_KEY}",
            snapshot=f"s3://{buckets.final_bucket}/snapshots/0002-20260101-000000000/",
        )
    )
    assert "Traceback" not in replayed.stderr + loaded.stderr + merged.stderr


@pytest.mark.usefixtures("moto")
def test_cli_reports_a_missing_object_without_starting_spark(buckets: "CdcSettings") -> None:
    result = _run_cli(_env(buckets), *_job_args(buckets, "missing.csv"))

    assert result.returncode == 1
    assert result.stderr == f"error: input not found: s3://{buckets.temp_bucket}/missing.csv\n"
    assert result.stdout == ""


@pytest.mark.usefixtures("moto")
def test_cli_reports_a_missing_dump(buckets: "CdcSettings", tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    result = _run_cli(_env(buckets), "dms", str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input file not found: {missing}\n"
    assert result.stdout == ""
