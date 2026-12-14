import re
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.report import format_report
from tests.shared.constants import STREAMING_SAMPLE_COUNTS, STREAMING_SAMPLE_FILES

MODULE = "pyspark_aws_projects.streaming"
TIMEOUT_SECONDS = 300
WATCH_SECONDS = "10"
SAMPLE_LINES = 5
TASKKILL_NOISE = re.compile(r"^SUCCESS: .*\n", re.MULTILINE)  # Windows: PySpark's shutdown prints it to stdout
MIC_ROW = re.compile(r"\|Mic\s*\|3\s*\|")

TextFolder = Callable[[Mapping[str, bytes]], Path]


def _clean(stdout: str) -> str:
    return TASKKILL_NOISE.sub("", stdout)


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
    )


@pytest.mark.usefixtures("local_writes")
def test_cli_once_prints_the_sample_report(text_folder: TextFolder) -> None:
    folder = text_folder(STREAMING_SAMPLE_FILES)

    result = _run_cli(str(folder))

    assert result.returncode == 0, result.stderr
    assert _clean(result.stdout) == format_report(WordCountReport(SAMPLE_LINES, STREAMING_SAMPLE_COUNTS))
    assert "[Stage" not in result.stderr
    assert "psutil" not in result.stderr


@pytest.mark.usefixtures("local_writes")
def test_cli_watch_prints_batches_until_the_timeout(text_folder: TextFolder) -> None:
    folder = text_folder(STREAMING_SAMPLE_FILES)

    result = _run_cli(str(folder), "--watch", "--timeout", WATCH_SECONDS)

    assert result.returncode == 0, result.stderr
    assert "Watching" in result.stdout
    assert "Batch: 0" in result.stdout
    assert MIC_ROW.search(result.stdout)


def test_cli_reports_missing_folder(tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    result = _run_cli(str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input folder not found: {missing}\n"
