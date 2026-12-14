from typing import TYPE_CHECKING

from pyspark.sql import functions as sf

from pyspark_aws_projects.employee_df.models import SalaryRange
from pyspark_aws_projects.employee_df.rows import (
    MAX_SALARY,
    MIN_SALARY,
    to_counts,
    to_pair_counts,
    to_salary_ranges,
    to_values,
)
from pyspark_aws_projects.employee_df.schema import DEPARTMENT, EMPLOYEE_SCHEMA, SALARY, STATE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def load_employees(spark: "SparkSession", path: str) -> "DataFrame":
    """Read the CSV at path with the employee schema, failing on malformed rows."""
    return spark.read.schema(EMPLOYEE_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(path)  # noqa: FBT003


def count_employees(employees: "DataFrame") -> int:
    return employees.count()


def department_names(employees: "DataFrame") -> list[str]:
    """Distinct department names, sorted A to Z."""
    rows = employees.select(DEPARTMENT).dropDuplicates([DEPARTMENT]).orderBy(DEPARTMENT).collect()
    return to_values(rows, DEPARTMENT)


def employees_per_department(employees: "DataFrame") -> dict[str, int]:
    return to_counts(employees.groupBy(DEPARTMENT).count().collect(), DEPARTMENT)


def employees_per_state(employees: "DataFrame") -> dict[str, int]:
    return to_counts(employees.groupBy(STATE).count().collect(), STATE)


def employees_per_state_and_department(employees: "DataFrame") -> dict[tuple[str, str], int]:
    return to_pair_counts(employees.groupBy(STATE, DEPARTMENT).count().collect(), STATE, DEPARTMENT)


def salary_ranges_by_department(employees: "DataFrame") -> list[SalaryRange]:
    """Min and max salary per department, ordered by max then min ascending."""
    ranges = employees.groupBy(DEPARTMENT).agg(sf.min(SALARY).alias(MIN_SALARY), sf.max(SALARY).alias(MAX_SALARY))
    return to_salary_ranges(ranges.orderBy(sf.col(MAX_SALARY).asc(), sf.col(MIN_SALARY).asc()).collect())
