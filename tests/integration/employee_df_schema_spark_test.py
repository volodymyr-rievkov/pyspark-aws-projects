from dataclasses import asdict
from pathlib import Path

from pyspark.sql import SparkSession

from pyspark_aws_projects.employee_df.schema import EMPLOYEE_SCHEMA, HEADER
from tests.shared.factories.employee import EmployeeFactory


def test_schema_reads_factory_lines_into_employee_values(spark: SparkSession, tmp_path: Path) -> None:
    employees = [
        EmployeeFactory.build(employee_id=1001),
        EmployeeFactory.build(employee_id=1002, salary=None),
    ]
    path = tmp_path / "employees.csv"
    lines = [HEADER, *(EmployeeFactory.build_line(**asdict(employee)) for employee in employees)]
    path.write_text("\n".join(lines) + "\n")

    frame = spark.read.schema(EMPLOYEE_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(str(path))

    assert [row.asDict() for row in frame.collect()] == [asdict(employee) for employee in employees]
