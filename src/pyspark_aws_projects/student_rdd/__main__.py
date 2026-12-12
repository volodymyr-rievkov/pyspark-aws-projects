import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.student_rdd.analysis import build_report, load_students
from pyspark_aws_projects.student_rdd.report import format_report

APP_NAME = "student-rdd"


def main(argv: Sequence[str] | None = None) -> int:
    """Print the student report for the CSV given on the command line."""
    parser = argparse.ArgumentParser(prog=APP_NAME)
    parser.add_argument("path", help="path to StudentData.csv")
    path = parser.parse_args(argv).path
    if not Path(path).is_file():
        sys.stderr.write(f"error: input file not found: {path}\n")
        return 1
    spark = create_spark_session(APP_NAME)
    try:
        report = build_report(load_students(spark.sparkContext, path))
        sys.stdout.write(format_report(report))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
