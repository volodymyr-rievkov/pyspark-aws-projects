from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

from pyspark.sql import Row
from pyspark.sql.types import IntegerType
from pyspark.util import PythonEvalType
from pytest_mock import MockerFixture

from pyspark_aws_projects.employee_df import analysis
from pyspark_aws_projects.employee_df.analysis import (
    average_bonus,
    bonus_above,
    build_report,
    count_employees,
    department_names,
    employees_per_department,
    employees_per_state,
    employees_per_state_and_department,
    load_employees,
    raised_salary_udf,
    salary_ranges_by_department,
    save_seniors,
    seniors,
    total_salary,
    with_raised_salary,
)
from pyspark_aws_projects.employee_df.models import EmployeeReport, SalaryRange
from pyspark_aws_projects.employee_df.rows import MAX_SALARY, MIN_SALARY
from pyspark_aws_projects.employee_df.rules import raised_salary
from pyspark_aws_projects.employee_df.schema import AGE, DEPARTMENT, EMPLOYEE_ID, EMPLOYEE_SCHEMA, SALARY, STATE
from tests.shared.constants import EMPLOYEE_SAMPLE_REPORT
from tests.shared.factories.employee import EmployeeFactory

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


def test_raised_salary_udf_wraps_the_rule_as_a_row_at_a_time_integer_udf() -> None:
    assert raised_salary_udf.func is raised_salary
    assert raised_salary_udf.returnType == IntegerType()
    assert raised_salary_udf.evalType == PythonEvalType.SQL_BATCHED_UDF


def test_average_bonus_returns_the_single_aggregate_value(frame: MagicMock, functions: MagicMock) -> None:
    frame.filter.return_value.agg.return_value.collect.return_value = [Row(**{"avg(bonus)": 1500.0})]

    assert average_bonus(cast("DataFrame", frame), "NY") == 1500.0
    functions.avg.assert_called_once_with("bonus")
    frame.filter.return_value.agg.assert_called_once_with(functions.avg.return_value)


def test_average_bonus_is_none_when_there_are_no_values(frame: MagicMock, functions: MagicMock) -> None:
    frame.filter.return_value.agg.return_value.collect.return_value = [Row(**{"avg(bonus)": None})]

    assert average_bonus(cast("DataFrame", frame), "NY") is None


def test_bonus_above_converts_rows_ordered_by_employee_id(frame: MagicMock, functions: MagicMock) -> None:
    functions.col.return_value.__gt__.return_value = True
    employee = EmployeeFactory.build()
    ordered = frame.filter.return_value.orderBy
    ordered.return_value.collect.return_value = [EmployeeFactory.build_row()]

    assert bonus_above(cast("DataFrame", frame), "NY", "Finance", 1.5) == [employee]
    frame.filter.assert_called_once()
    ordered.assert_called_once_with(EMPLOYEE_ID)


def test_with_raised_salary_replaces_salary_with_the_udf_result(
    frame: MagicMock, functions: MagicMock, mocker: MockerFixture
) -> None:
    udf = mocker.patch.object(analysis, "raised_salary_udf")

    result = with_raised_salary(cast("DataFrame", frame))

    udf.assert_called_once_with(functions.col.return_value, functions.col.return_value)
    assert [call.args for call in functions.col.call_args_list] == [(AGE,), (SALARY,)]
    frame.withColumn.assert_called_once_with(SALARY, udf.return_value)
    assert result is frame.withColumn.return_value


def test_total_salary_returns_the_sum(frame: MagicMock, functions: MagicMock) -> None:
    frame.agg.return_value.collect.return_value = [Row(**{"sum(salary)": 9})]

    assert total_salary(cast("DataFrame", frame)) == 9
    functions.sum.assert_called_once_with(SALARY)
    frame.agg.assert_called_once_with(functions.sum.return_value)


def test_total_salary_is_zero_when_the_sum_is_null(frame: MagicMock, functions: MagicMock) -> None:
    frame.agg.return_value.collect.return_value = [Row(**{"sum(salary)": None})]

    assert total_salary(cast("DataFrame", frame)) == 0


def test_seniors_filters_once(frame: MagicMock, functions: MagicMock) -> None:
    functions.col.return_value.__gt__.return_value = True
    assert seniors(cast("DataFrame", frame)) is frame.filter.return_value
    functions.col.assert_called_once_with(AGE)
    frame.filter.assert_called_once()


def test_save_seniors_writes_one_csv_file_of_the_filtered_frame(frame: MagicMock, functions: MagicMock) -> None:
    functions.col.return_value.__gt__.return_value = True
    save_seniors(cast("DataFrame", frame), "out")

    frame.filter.assert_called_once()
    frame.filter.return_value.coalesce.assert_called_once_with(1)
    writer = frame.filter.return_value.coalesce.return_value.write
    writer.mode.assert_called_once_with("overwrite")
    writer.mode.return_value.option.assert_called_once_with("header", True)
    writer.mode.return_value.option.return_value.csv.assert_called_once_with("out")


def _patch_wrappers(mocker: MockerFixture) -> dict[str, MagicMock]:
    report = EMPLOYEE_SAMPLE_REPORT
    values = {
        "count_employees": report.total_employees,
        "department_names": report.departments,
        "employees_per_department": report.employees_per_department,
        "employees_per_state": report.employees_per_state,
        "employees_per_state_and_department": report.employees_per_state_and_department,
        "salary_ranges_by_department": report.salary_ranges,
        "average_bonus": report.average_bonus,
        "bonus_above": report.bonus_above_average,
        "total_salary": report.total_salary,
        "with_raised_salary": MagicMock(name="raised"),
        "seniors": MagicMock(name="seniors"),
    }
    patched = {name: mocker.patch.object(analysis, name, return_value=value) for name, value in values.items()}
    patched["seniors"].return_value.count.return_value = report.raised_employees
    patched["total_salary"].side_effect = [report.total_salary, report.total_salary_after_raise]
    return patched


def test_build_report_caches_and_maps_every_wrapper_into_its_field(frame: MagicMock, mocker: MockerFixture) -> None:
    patched = _patch_wrappers(mocker)

    assert build_report(cast("DataFrame", frame)) == EMPLOYEE_SAMPLE_REPORT
    frame.cache.assert_called_once_with()
    patched["seniors"].assert_called_once_with(frame.cache.return_value)
    patched["with_raised_salary"].assert_called_once_with(frame.cache.return_value)
    patched["total_salary"].assert_any_call(patched["with_raised_salary"].return_value)
    patched["bonus_above"].assert_called_once_with(frame.cache.return_value, "NY", "Finance", 1500.0)


def test_build_report_skips_the_bonus_filter_when_there_is_no_average(frame: MagicMock, mocker: MockerFixture) -> None:
    patched = _patch_wrappers(mocker)
    patched["average_bonus"].return_value = None

    report = build_report(cast("DataFrame", frame))

    assert isinstance(report, EmployeeReport)
    assert report.average_bonus is None
    assert report.bonus_above_average == []
    patched["bonus_above"].assert_not_called()
