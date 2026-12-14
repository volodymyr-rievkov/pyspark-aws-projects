import argparse
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path

from pyspark_aws_projects.als_recommender.pipeline import (
    load_movies,
    load_ratings,
    run_pipeline,
    save_recommendations,
)
from pyspark_aws_projects.als_recommender.report import format_report
from pyspark_aws_projects.als_recommender.tuning import COURSE_GRID, DEFAULT_BLOCKS, DEFAULT_SEED, SMALL_GRID
from pyspark_aws_projects.common.spark_session import create_spark_session

APP_NAME = "als-recommender"


def positive_int(value: str) -> int:
    """Parse an integer of at least 1 for argparse."""
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be a positive integer: {value}")  # noqa: TRY003
    return number


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog=APP_NAME)
    parser.add_argument("ratings", help="path to ratings.csv")
    parser.add_argument("movies", help="path to movies.csv")
    parser.add_argument("--output", metavar="DIR", default=None, help="directory to save all recommendations as CSV")
    parser.add_argument("--seed", metavar="N", type=int, default=DEFAULT_SEED, help="seed for the split and training")
    parser.add_argument(
        "--blocks",
        metavar="N",
        type=positive_int,
        default=DEFAULT_BLOCKS,
        help="ALS user/item blocks, 1 is fastest on small data",
    )
    parser.add_argument("--course-grid", action="store_true", help="the course's full grid, much slower")
    return parser.parse_args(argv)


def _missing_file(paths: Sequence[str]) -> str | None:
    return next((path for path in paths if not Path(path).is_file()), None)


def main(argv: Sequence[str] | None = None) -> int:
    """Print the recommender report for the two CSVs given on the command line, optionally saving the rows."""
    args = _parse_args(argv)
    missing = _missing_file([args.ratings, args.movies])
    if missing is not None:
        sys.stderr.write(f"error: input file not found: {missing}\n")
        return 1
    tuning = replace(COURSE_GRID if args.course_grid else SMALL_GRID, blocks=args.blocks)
    spark = create_spark_session(APP_NAME)
    try:
        report, frame = run_pipeline(
            load_ratings(spark, args.ratings), load_movies(spark, args.movies), tuning, args.seed
        )
        sys.stdout.write(format_report(report))
        if args.output is not None:
            save_recommendations(frame, args.output)
            sys.stdout.write(f"Saved {len(report.recommendations)} recommendations to {args.output}\n")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
