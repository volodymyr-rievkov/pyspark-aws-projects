from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.employee_df.analysis import load_employees, save_seniors
from pyspark_aws_projects.employee_df.rules import SENIOR_AGE
from pyspark_aws_projects.employee_df.schema import HEADER
from tests.shared.constants import EMPLOYEE_SAMPLE
from tests.shared.factories.employee import EmployeeFactory

CsvWriter = Callable[[Sequence[str]], Path]

pytestmark = pytest.mark.usefixtures("local_writes")


def _sample_seniors() -> list[dict[str, object]]:
    seniors = [employee for employee in EMPLOYEE_SAMPLE if employee.age > SENIOR_AGE]
    return sorted((asdict(employee) for employee in seniors), key=lambda row: row["employee_id"])


def _save(spark: SparkSession, employee_csv: CsvWriter, output: Path) -> None:
    lines = [EmployeeFactory.build_line(**asdict(employee)) for employee in EMPLOYEE_SAMPLE]
    save_seniors(load_employees(spark, str(employee_csv(lines))), str(output))


def test_save_seniors_writes_one_csv_with_header(spark: SparkSession, employee_csv: CsvWriter, tmp_path: Path) -> None:
    output = tmp_path / "out"

    _save(spark, employee_csv, output)

    parts = list(output.glob("part-*.csv"))
    assert len(parts) == 1
    assert parts[0].read_text(encoding="utf-8").splitlines()[0] == HEADER


def test_saved_rows_are_the_seniors_with_original_salaries(
    spark: SparkSession, employee_csv: CsvWriter, tmp_path: Path
) -> None:
    output = tmp_path / "out"

    _save(spark, employee_csv, output)

    rows = load_employees(spark, str(output)).collect()
    saved = sorted((row.asDict() for row in rows), key=lambda row: row["employee_id"])
    assert saved == _sample_seniors()


def test_second_save_overwrites_with_same_row_count(
    spark: SparkSession, employee_csv: CsvWriter, tmp_path: Path
) -> None:
    output = tmp_path / "out"
    _save(spark, employee_csv, output)

    _save(spark, employee_csv, output)

    assert load_employees(spark, str(output)).count() == len(_sample_seniors())
