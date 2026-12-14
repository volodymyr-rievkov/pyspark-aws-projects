import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.employee_df.analysis import build_report, load_employees, save_seniors
from pyspark_aws_projects.employee_df.report import format_report
from pyspark_aws_projects.employee_df.rules import SENIOR_AGE

APP_NAME = "employee-df"


def main(argv: Sequence[str] | None = None) -> int:
    """Print the employee report for the CSV given on the command line, optionally saving the seniors."""
    parser = argparse.ArgumentParser(prog=APP_NAME)
    parser.add_argument("path", help="path to OfficeDataProject.csv")
    parser.add_argument(
        "--output",
        metavar="DIR",
        default=None,
        help=f"directory to save employees older than {SENIOR_AGE} as CSV",
    )
    args = parser.parse_args(argv)
    if not Path(args.path).is_file():
        sys.stderr.write(f"error: input file not found: {args.path}\n")
        return 1
    spark = create_spark_session(APP_NAME)
    try:
        employees = load_employees(spark, args.path)
        sys.stdout.write(format_report(build_report(employees)))
        if args.output is not None:
            save_seniors(employees, args.output)
            sys.stdout.write(f"Saved employees older than {SENIOR_AGE} to {args.output}\n")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
