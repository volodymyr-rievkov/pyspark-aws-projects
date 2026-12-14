import subprocess
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest

from pyspark_aws_projects.employee_df.rules import SENIOR_AGE
from tests.shared.constants import EMPLOYEE_SAMPLE
from tests.shared.factories.employee import EmployeeFactory

MODULE = "pyspark_aws_projects.employee_df"
TIMEOUT_SECONDS = 300

CsvWriter = Callable[[Sequence[str]], Path]


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
    )


def _sample_csv(employee_csv: CsvWriter) -> Path:
    return employee_csv([EmployeeFactory.build_line(**asdict(employee)) for employee in EMPLOYEE_SAMPLE])


def test_cli_prints_report_for_csv(employee_csv: CsvWriter) -> None:
    result = _run_cli(str(_sample_csv(employee_csv)))

    assert result.returncode == 0, result.stderr
    assert f"Employees: {len(EMPLOYEE_SAMPLE)}\n" in result.stdout
    assert "[Stage" not in result.stderr
    assert "psutil" not in result.stderr


def test_cli_reports_missing_file(tmp_path: Path) -> None:
    missing = tmp_path / "missing.csv"

    result = _run_cli(str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input file not found: {missing}\n"


@pytest.mark.usefixtures("local_writes")
def test_cli_saves_seniors_with_output(employee_csv: CsvWriter, tmp_path: Path) -> None:
    output = tmp_path / "seniors"

    result = _run_cli(str(_sample_csv(employee_csv)), "--output", str(output))

    assert result.returncode == 0, result.stderr
    assert f"Saved employees older than {SENIOR_AGE} to {output}\n" in result.stdout
    assert list(output.glob("part-*.csv"))
