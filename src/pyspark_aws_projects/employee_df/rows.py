from collections.abc import Sequence
from typing import Any

from pyspark.sql import Row

from pyspark_aws_projects.employee_df.models import Employee, SalaryRange
from pyspark_aws_projects.employee_df.schema import DEPARTMENT

COUNT = "count"
MIN_SALARY = "min_salary"
MAX_SALARY = "max_salary"
BLANK = "(blank)"


def _key(value: str | None) -> str:
    return BLANK if value is None else value


def to_values(rows: Sequence[Row], column: str) -> list[str]:
    """Collect one column as strings, in order, with null as BLANK."""
    return [_key(row[column]) for row in rows]


def to_counts(rows: Sequence[Row], key: str) -> dict[str, int]:
    """Map each key to its count column (row["count"], not tuple.count)."""
    return {_key(row[key]): row[COUNT] for row in rows}


def to_pair_counts(rows: Sequence[Row], first: str, second: str) -> dict[tuple[str, str], int]:
    """Map each (first, second) key pair to its count column."""
    return {(_key(row[first]), _key(row[second])): row[COUNT] for row in rows}


def to_salary_ranges(rows: Sequence[Row]) -> list[SalaryRange]:
    """Convert aggregated rows to SalaryRanges, in order."""
    return [SalaryRange(_key(row[DEPARTMENT]), row[MIN_SALARY], row[MAX_SALARY]) for row in rows]


def to_employees(rows: Sequence[Row]) -> list[Employee]:
    """Convert full-width rows to Employees, in order."""
    return [Employee(**row.asDict()) for row in rows]


def single_value(rows: Sequence[Row]) -> Any:  # noqa: ANN401
    """Return the only cell of a one-row global aggregate."""
    return rows[0][0]
