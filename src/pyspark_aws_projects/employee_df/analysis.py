from typing import TYPE_CHECKING

from pyspark.sql import functions as sf
from pyspark.sql.types import IntegerType

from pyspark_aws_projects.employee_df.models import Employee, EmployeeReport, SalaryRange
from pyspark_aws_projects.employee_df.rows import (
    MAX_SALARY,
    MIN_SALARY,
    single_value,
    to_counts,
    to_employees,
    to_pair_counts,
    to_salary_ranges,
    to_values,
)
from pyspark_aws_projects.employee_df.rules import BONUS_DEPARTMENT, BONUS_STATE, SENIOR_AGE, raised_salary
from pyspark_aws_projects.employee_df.schema import (
    AGE,
    BONUS,
    DEPARTMENT,
    EMPLOYEE_ID,
    EMPLOYEE_SCHEMA,
    SALARY,
    STATE,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

raised_salary_udf = sf.udf(raised_salary, IntegerType(), useArrow=False)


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


def average_bonus(employees: "DataFrame", state: str) -> float | None:
    """Average bonus over every employee in the state, or None when there are no values."""
    average: float | None = single_value(employees.filter(sf.col(STATE) == state).agg(sf.avg(BONUS)).collect())
    return average


def bonus_above(employees: "DataFrame", state: str, department: str, threshold: float) -> list[Employee]:
    """Employees of the state and department whose bonus is strictly above the threshold, by id."""
    matching = employees.filter(
        (sf.col(STATE) == state) & (sf.col(DEPARTMENT) == department) & (sf.col(BONUS) > threshold)
    )
    return to_employees(matching.orderBy(EMPLOYEE_ID).collect())


def with_raised_salary(employees: "DataFrame") -> "DataFrame":
    """Replace salary with the raised salary computed by the UDF."""
    return employees.withColumn(SALARY, raised_salary_udf(sf.col(AGE), sf.col(SALARY)))


def total_salary(employees: "DataFrame") -> int:
    return single_value(employees.agg(sf.sum(SALARY)).collect()) or 0


def seniors(employees: "DataFrame") -> "DataFrame":
    """Employees strictly older than the senior age."""
    return employees.filter(sf.col(AGE) > SENIOR_AGE)


def save_seniors(employees: "DataFrame", path: str) -> None:
    """Write the seniors as one CSV file with a header, replacing any previous output."""
    seniors(employees).coalesce(1).write.mode("overwrite").option("header", True).csv(path)  # noqa: FBT003


def _bonus_task(employees: "DataFrame") -> tuple[float | None, list[Employee]]:
    """Task 8: the average bonus, and the employees above it (none when there is no average)."""
    average = average_bonus(employees, BONUS_STATE)
    return average, ([] if average is None else bonus_above(employees, BONUS_STATE, BONUS_DEPARTMENT, average))


def build_report(employees: "DataFrame") -> EmployeeReport:
    """Run every task on the cached employees and collect the answers."""
    employees = employees.cache()
    average, above_average = _bonus_task(employees)
    return EmployeeReport(
        total_employees=count_employees(employees),
        departments=department_names(employees),
        employees_per_department=employees_per_department(employees),
        employees_per_state=employees_per_state(employees),
        employees_per_state_and_department=employees_per_state_and_department(employees),
        salary_ranges=salary_ranges_by_department(employees),
        average_bonus=average,
        bonus_above_average=above_average,
        raised_employees=seniors(employees).count(),
        total_salary=total_salary(employees),
        total_salary_after_raise=total_salary(with_raised_salary(employees)),
    )
