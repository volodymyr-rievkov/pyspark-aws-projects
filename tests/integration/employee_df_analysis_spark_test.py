from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.employee_df.analysis import (
    average_bonus,
    build_report,
    count_employees,
    load_employees,
    total_salary,
    with_raised_salary,
)
from pyspark_aws_projects.employee_df.schema import HEADER, SALARY
from tests.shared.constants import EMPLOYEE_SAMPLE, EMPLOYEE_SAMPLE_REPORT
from tests.shared.factories.employee import EmployeeFactory

CsvWriter = Callable[[Sequence[str]], Path]


def test_build_report_matches_hand_computed_sample(spark: SparkSession, employee_csv: CsvWriter) -> None:
    path = employee_csv([EmployeeFactory.build_line(**asdict(e)) for e in EMPLOYEE_SAMPLE])

    report = build_report(load_employees(spark, str(path)))

    assert report == EMPLOYEE_SAMPLE_REPORT


def test_crlf_and_blank_lines_are_skipped(spark: SparkSession, tmp_path: Path) -> None:
    lines = [EmployeeFactory.build_line(employee_id=1), "", EmployeeFactory.build_line(employee_id=2)]
    path = tmp_path / "crlf.csv"
    path.write_bytes("\r\n".join([HEADER, *lines]).encode() + b"\r\n")

    assert count_employees(load_employees(spark, str(path))) == len(lines) - 1


def test_header_only_file_gives_empty_answers(spark: SparkSession, employee_csv: CsvWriter) -> None:
    employees = load_employees(spark, str(employee_csv([])))

    assert count_employees(employees) == 0
    assert average_bonus(employees, "NY") is None
    assert total_salary(employees) == 0


@pytest.mark.parametrize("line", ["1,Ann,HR,NY,abc,30,500", "1,Ann,HR,NY,100"], ids=["bad-integer", "too-few-fields"])
def test_malformed_rows_fail_fast(spark: SparkSession, employee_csv: CsvWriter, line: str) -> None:
    employees = load_employees(spark, str(employee_csv([line])))

    # build_report reads every column; a bare count() prunes columns and does not parse them
    with pytest.raises(Exception, match="MALFORMED_RECORD_IN_PARSING"):
        build_report(employees)


def test_empty_salary_stays_null_through_the_udf(spark: SparkSession, employee_csv: CsvWriter) -> None:
    lines = [EmployeeFactory.build_line(employee_id=1, salary=None, age=50), EmployeeFactory.build_line(employee_id=2)]
    employees = load_employees(spark, str(employee_csv(lines)))

    raised = with_raised_salary(employees)

    assert sorted(row[SALARY] is None for row in raised.collect()) == [False, True]
    assert total_salary(raised) == EmployeeFactory.build().salary
