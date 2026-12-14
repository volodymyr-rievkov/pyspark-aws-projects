from dataclasses import asdict, astuple, replace
from typing import Any

from pyspark.sql import Row

from pyspark_aws_projects.employee_df.models import Employee

_DEFAULT = Employee(
    employee_id=1000, employee_name="Nitz Leif", department="Marketing", state="CA", salary=6131, age=26, bonus=543
)


class EmployeeFactory:
    @staticmethod
    def build(**overrides: Any) -> Employee:
        return replace(_DEFAULT, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        """CSV line in schema column order; a None field becomes an empty field."""
        employee = EmployeeFactory.build(**overrides)
        return ",".join("" if value is None else str(value) for value in astuple(employee))

    @staticmethod
    def build_row(**overrides: Any) -> Row:
        return Row(**asdict(EmployeeFactory.build(**overrides)))
