from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.employee_df.analysis import build_report, load_employees
from tests.shared.constants import EMPLOYEE_REFERENCE_BONUS_IDS, EMPLOYEE_REFERENCE_REPORT

DATA_FILE = Path(__file__).resolve().parents[2] / "data" / "OfficeDataProject.csv"

pytestmark = pytest.mark.skipif(not DATA_FILE.is_file(), reason="data/OfficeDataProject.csv is not present")


def test_report_matches_reference_answers(spark: SparkSession) -> None:
    report = build_report(load_employees(spark, str(DATA_FILE)))
    expected = EMPLOYEE_REFERENCE_REPORT

    assert report.total_employees == expected.total_employees
    assert report.departments == expected.departments
    assert report.employees_per_department == expected.employees_per_department
    assert report.employees_per_state == expected.employees_per_state
    assert report.employees_per_state_and_department == expected.employees_per_state_and_department
    assert report.salary_ranges == expected.salary_ranges
    assert report.average_bonus == pytest.approx(expected.average_bonus, abs=0.005)
    assert [employee.employee_id for employee in report.bonus_above_average] == EMPLOYEE_REFERENCE_BONUS_IDS
    assert report.raised_employees == expected.raised_employees
    assert report.total_salary == expected.total_salary
    assert report.total_salary_after_raise == expected.total_salary_after_raise
