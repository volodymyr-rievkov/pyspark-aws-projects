from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

from pyspark.sql import Row

from pyspark_aws_projects.employee_df.analysis import (
    count_employees,
    department_names,
    employees_per_department,
    employees_per_state,
    employees_per_state_and_department,
    load_employees,
    salary_ranges_by_department,
)
from pyspark_aws_projects.employee_df.models import SalaryRange
from pyspark_aws_projects.employee_df.rows import MAX_SALARY, MIN_SALARY
from pyspark_aws_projects.employee_df.schema import DEPARTMENT, EMPLOYEE_SCHEMA, SALARY, STATE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def test_load_employees_chains_the_reader_and_returns_the_result() -> None:
    spark = MagicMock(name="spark")
    reader = spark.read.schema.return_value.option.return_value.option.return_value

    result = load_employees(cast("SparkSession", spark), "in.csv")

    spark.read.schema.assert_called_once_with(EMPLOYEE_SCHEMA)
    spark.read.schema.return_value.option.assert_called_once_with("header", True)
    spark.read.schema.return_value.option.return_value.option.assert_called_once_with("mode", "FAILFAST")
    reader.csv.assert_called_once_with("in.csv")
    assert result is reader.csv.return_value


def test_count_employees_returns_the_row_count(frame: MagicMock) -> None:
    frame.count.return_value = 7

    assert count_employees(cast("DataFrame", frame)) == 7


def test_department_names_selects_distinct_sorted_departments(frame: MagicMock) -> None:
    ordered = frame.select.return_value.dropDuplicates.return_value.orderBy.return_value
    ordered.collect.return_value = [Row(department="A"), Row(department=None)]

    assert department_names(cast("DataFrame", frame)) == ["A", "(blank)"]
    frame.select.assert_called_once_with(DEPARTMENT)
    frame.select.return_value.dropDuplicates.assert_called_once_with([DEPARTMENT])
    frame.select.return_value.dropDuplicates.return_value.orderBy.assert_called_once_with(DEPARTMENT)


def test_employees_per_department_groups_by_department(frame: MagicMock) -> None:
    frame.groupBy.return_value.count.return_value.collect.return_value = [Row(department="HR", count=3)]

    assert employees_per_department(cast("DataFrame", frame)) == {"HR": 3}
    frame.groupBy.assert_called_once_with(DEPARTMENT)


def test_employees_per_state_groups_by_state(frame: MagicMock) -> None:
    frame.groupBy.return_value.count.return_value.collect.return_value = [Row(state="NY", count=2)]

    assert employees_per_state(cast("DataFrame", frame)) == {"NY": 2}
    frame.groupBy.assert_called_once_with(STATE)


def test_employees_per_state_and_department_groups_by_both(frame: MagicMock) -> None:
    frame.groupBy.return_value.count.return_value.collect.return_value = [Row(state="NY", department="HR", count=1)]

    assert employees_per_state_and_department(cast("DataFrame", frame)) == {("NY", "HR"): 1}
    frame.groupBy.assert_called_once_with(STATE, DEPARTMENT)


def test_salary_ranges_by_department_aggregates_min_and_max(frame: MagicMock, functions: MagicMock) -> None:
    grouped = frame.groupBy.return_value
    grouped.agg.return_value.orderBy.return_value.collect.return_value = [
        Row(department="HR", min_salary=1, max_salary=2)
    ]

    assert salary_ranges_by_department(cast("DataFrame", frame)) == [SalaryRange("HR", 1, 2)]
    frame.groupBy.assert_called_once_with(DEPARTMENT)
    functions.min.assert_called_once_with(SALARY)
    functions.max.assert_called_once_with(SALARY)
    functions.min.return_value.alias.assert_called_once_with(MIN_SALARY)
    functions.max.return_value.alias.assert_called_once_with(MAX_SALARY)
    grouped.agg.assert_called_once_with(
        functions.min.return_value.alias.return_value, functions.max.return_value.alias.return_value
    )
    ordered = grouped.agg.return_value.orderBy
    ordered.assert_called_once_with(
        functions.col.return_value.asc.return_value, functions.col.return_value.asc.return_value
    )
    assert [call.args for call in functions.col.call_args_list] == [(MAX_SALARY,), (MIN_SALARY,)]
