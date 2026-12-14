from pyspark.sql import Row

from pyspark_aws_projects.employee_df.models import SalaryRange
from pyspark_aws_projects.employee_df.rows import (
    BLANK,
    MAX_SALARY,
    MIN_SALARY,
    single_value,
    to_counts,
    to_employees,
    to_pair_counts,
    to_salary_ranges,
    to_values,
)
from pyspark_aws_projects.employee_df.schema import DEPARTMENT, STATE
from tests.shared.factories.employee import EmployeeFactory


def test_to_values_keeps_order() -> None:
    rows = [EmployeeFactory.build_row(department="B"), EmployeeFactory.build_row(department="A")]

    assert to_values(rows, DEPARTMENT) == ["B", "A"]


def test_to_values_maps_null_to_blank() -> None:
    assert to_values([Row(department=None)], DEPARTMENT) == [BLANK]


def test_to_values_empty() -> None:
    assert to_values([], DEPARTMENT) == []


def test_to_counts_reads_count_column_not_tuple_count() -> None:
    assert to_counts([Row(department="HR", count=3)], DEPARTMENT) == {"HR": 3}


def test_to_counts_maps_null_key_to_blank_and_keeps_order() -> None:
    rows = [Row(department="B", count=1), Row(department=None, count=2), Row(department="A", count=3)]

    assert list(to_counts(rows, DEPARTMENT).items()) == [("B", 1), (BLANK, 2), ("A", 3)]


def test_to_counts_empty() -> None:
    assert to_counts([], DEPARTMENT) == {}


def test_to_pair_counts_builds_tuple_keys() -> None:
    rows = [Row(state="NY", department="HR", count=4)]

    assert to_pair_counts(rows, STATE, DEPARTMENT) == {("NY", "HR"): 4}


def test_to_pair_counts_maps_null_in_either_position_to_blank() -> None:
    rows = [Row(state=None, department="HR", count=1), Row(state="CA", department=None, count=2)]

    assert to_pair_counts(rows, STATE, DEPARTMENT) == {(BLANK, "HR"): 1, ("CA", BLANK): 2}


def test_to_pair_counts_empty() -> None:
    assert to_pair_counts([], STATE, DEPARTMENT) == {}


def test_to_salary_ranges_keeps_order() -> None:
    rows = [
        Row(department="B", min_salary=1, max_salary=5),
        Row(department="A", min_salary=2, max_salary=3),
    ]

    assert to_salary_ranges(rows) == [SalaryRange("B", 1, 5), SalaryRange("A", 2, 3)]


def test_to_salary_ranges_maps_null_department_to_blank() -> None:
    rows = [Row(**{DEPARTMENT: None, MIN_SALARY: 1, MAX_SALARY: 2})]

    assert to_salary_ranges(rows) == [SalaryRange(BLANK, 1, 2)]


def test_to_salary_ranges_empty() -> None:
    assert to_salary_ranges([]) == []


def test_to_employees_round_trips_factory_row() -> None:
    assert to_employees([EmployeeFactory.build_row(bonus=7)]) == [EmployeeFactory.build(bonus=7)]


def test_to_employees_keeps_order_and_empty() -> None:
    rows = [EmployeeFactory.build_row(employee_id=2), EmployeeFactory.build_row(employee_id=1)]

    assert [e.employee_id for e in to_employees(rows)] == [2, 1]
    assert to_employees([]) == []


def test_single_value_returns_first_cell() -> None:
    assert single_value([Row(x=1.5)]) == 1.5


def test_single_value_returns_none_for_null() -> None:
    assert single_value([Row(x=None)]) is None
