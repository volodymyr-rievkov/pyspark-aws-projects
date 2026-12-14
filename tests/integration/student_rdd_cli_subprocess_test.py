import subprocess
import sys
from pathlib import Path

from pyspark_aws_projects.student_rdd.parsing import HEADER
from tests.shared.factories.student import StudentFactory

MODULE = "pyspark_aws_projects.student_rdd"
TIMEOUT_SECONDS = 180


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
    )


def test_cli_prints_report_for_csv(tmp_path: Path) -> None:
    lines = [StudentFactory.build_line(marks=marks) for marks in (50, 51, 80)]
    csv = tmp_path / "students.csv"
    csv.write_text("\n".join([HEADER, *lines]) + "\n", encoding="utf-8")

    result = _run_cli(str(csv))

    assert result.returncode == 0, result.stderr
    assert "Students: 3\n" in result.stdout
    assert "Passed: 2, Failed: 1\n" in result.stdout
    assert "[Stage" not in result.stderr
    assert "psutil" not in result.stderr


def test_cli_reports_missing_file(tmp_path: Path) -> None:
    missing = tmp_path / "missing.csv"

    result = _run_cli(str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input file not found: {missing}\n"
