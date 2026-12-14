from dataclasses import replace

import pytest

from pyspark_aws_projects.employee_df.models import EmployeeReport, SalaryRange
from pyspark_aws_projects.employee_df.report import format_report
from tests.shared.constants import EMPLOYEE_SAMPLE_REPORT
from tests.shared.factories.employee import EmployeeFactory

SAMPLE_TEXT = """\
Employees: 8
Departments (3): Finance, HR, Sales

Employees by department
Department  Employees
Finance             5
HR                  2
Sales               1

Employees by state
State  Employees
CA             3
NY             5

Employees by state and department
State  Finance  HR  Sales
CA           1   1      1
NY           4   1      0

Salary range by department (ascending by max, then min)
Department  Min salary  Max salary
Sales             4500        4500
HR                2000        6000
Finance           3000        6000

Average bonus in NY: 1500.00
Finance employees in NY with a bonus above it: 2
ID    Name     Bonus
1003  Dan Cho   1600
1007  Cid Fox   1800

Salary raise (+500 when age > 45): 3 employees
Total salary: 34000 -> 35500
"""

EMPTY_TEXT = """\
Employees: 0
Departments (0): (none)

Employees by department
(none)

Employees by state
(none)

Employees by state and department
(none)

Salary range by department (ascending by max, then min)
(none)

Average bonus in NY: -
Finance employees in NY with a bonus above it: 0
(none)

Salary raise (+500 when age > 45): 0 employees
Total salary: 0 -> 0
"""

EMPTY_REPORT = EmployeeReport(
    total_employees=0,
    departments=[],
    employees_per_department={},
    employees_per_state={},
    employees_per_state_and_department={},
    salary_ranges=[],
    average_bonus=None,
    bonus_above_average=[],
    raised_employees=0,
    total_salary=0,
    total_salary_after_raise=0,
)


def test_format_report_renders_the_sample_report_exactly() -> None:
    assert format_report(EMPLOYEE_SAMPLE_REPORT) == SAMPLE_TEXT


def test_format_report_renders_the_empty_report_exactly() -> None:
    assert format_report(EMPTY_REPORT) == EMPTY_TEXT


def test_format_report_rounds_the_average_to_two_decimals() -> None:
    report = replace(EMPLOYEE_SAMPLE_REPORT, average_bonus=1251.3468208092486)

    assert "Average bonus in NY: 1251.35\n" in format_report(report)


def test_format_report_sorts_count_keys_inserted_unsorted() -> None:
    report = replace(
        EMPLOYEE_SAMPLE_REPORT,
        employees_per_department={"Sales": 1, "Finance": 5, "HR": 2},
        employees_per_state={"NY": 5, "CA": 3},
        employees_per_state_and_department={("NY", "HR"): 1, ("CA", "Sales"): 1, ("NY", "Finance"): 4},
    )

    sections = format_report(report).split("\n\n")

    assert sections[1:3] == SAMPLE_TEXT.split("\n\n")[1:3]
    assert sections[3] == (
        "Employees by state and department\n"
        "State  Finance  HR  Sales\n"
        "CA           0   0      1\n"
        "NY           4   1      0"
    )


def test_format_report_keeps_the_given_order_of_ranges_and_bonus_rows() -> None:
    first, second = EmployeeFactory.build(employee_id=9, bonus=1), EmployeeFactory.build(employee_id=2, bonus=2)
    report = replace(
        EMPLOYEE_SAMPLE_REPORT,
        salary_ranges=[SalaryRange("Z", 1, 2), SalaryRange("A", 3, 4)],
        bonus_above_average=[first, second],
    )

    sections = format_report(report).split("\n\n")

    assert sections[4].splitlines()[2:] == [
        f"{'Z':<10}  {1:>10}  {2:>10}",
        f"{'A':<10}  {3:>10}  {4:>10}",
    ]
    assert sections[5].splitlines()[2:] == ["ID  Name       Bonus", "9   Nitz Leif      1", "2   Nitz Leif      2"]


def test_format_report_prints_a_zero_for_a_missing_matrix_pair() -> None:
    assert "NY           4   1      0" in format_report(EMPLOYEE_SAMPLE_REPORT).splitlines()


@pytest.mark.parametrize("report", [EMPLOYEE_SAMPLE_REPORT, EMPTY_REPORT])
def test_format_report_has_no_trailing_whitespace(report: EmployeeReport) -> None:
    text = format_report(report)

    assert text.endswith("\n")
    assert all(line == line.rstrip() for line in text.splitlines())
