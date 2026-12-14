import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from pyspark_aws_projects.common.cli import positive_int
from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.etl_postgres.pipeline import (
    DEFAULT_TOP,
    SAVE_MODES,
    SPARK_CONFIG,
    read_lines,
    save_counts,
    summarize,
)
from pyspark_aws_projects.etl_postgres.report import format_report
from pyspark_aws_projects.etl_postgres.settings import PostgresSettings, load_settings

APP_NAME = "etl-postgres"


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog=APP_NAME)
    parser.add_argument("path", help="text file to count, e.g. data/etl_postgres/WordData.txt")
    parser.add_argument(
        "--mode",
        choices=SAVE_MODES,
        default=SAVE_MODES[0],
        help="overwrite empties the table first; append adds rows",
    )
    parser.add_argument(
        "--top", metavar="N", type=positive_int, default=DEFAULT_TOP, help="how many top words to print"
    )
    return parser.parse_args(argv)


def _check_inputs(path: str, environ: Mapping[str, str]) -> PostgresSettings | None:
    """Return the settings, or None after writing the error when the file or the password is missing."""
    if not Path(path).is_file():
        sys.stderr.write(f"error: input file not found: {path}\n")
        return None
    try:
        return load_settings(environ)
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return None


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int:
    """Count the words of a text file, save them to Postgres and print a summary."""
    args = _parse_args(argv)
    settings = _check_inputs(args.path, os.environ if environ is None else environ)
    if settings is None:
        return 1
    spark = create_spark_session(APP_NAME, config=SPARK_CONFIG)
    try:
        lines = read_lines(spark, args.path)
        counts = count_words(lines)
        save_counts(counts, settings, args.mode)
        sys.stdout.write(format_report(summarize(lines, counts, args.top), settings.table, args.mode))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
