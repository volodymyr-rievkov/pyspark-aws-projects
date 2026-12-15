import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from pyspark_aws_projects.common.cli import positive_int
from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.streaming.report import format_report
from pyspark_aws_projects.streaming.stream import SPARK_CONFIG, count_once, read_lines, watch

APP_NAME = "streaming-wordcount"


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog=APP_NAME)
    parser.add_argument("folder", help="folder of text files to count")
    parser.add_argument(
        "--watch", action="store_true", help="keep watching the folder and print the counts after every batch"
    )
    parser.add_argument(
        "--timeout",
        metavar="SECONDS",
        type=positive_int,
        default=None,
        help="with --watch, stop after this many seconds",
    )
    parser.add_argument(
        "--checkpoint", metavar="DIR", default=None, help="keep counts and the files already read between runs"
    )
    args = parser.parse_args(argv)
    if args.timeout is not None and not args.watch:
        parser.error("--timeout needs --watch")
    return args


def main(argv: Sequence[str] | None = None) -> int:
    """Count the words of a folder of text files, once or continuously."""
    args = _parse_args(argv)
    if not Path(args.folder).is_dir():
        sys.stderr.write(f"error: input folder not found: {args.folder}\n")
        return 1
    spark = create_spark_session(APP_NAME, config=SPARK_CONFIG)
    try:
        counts = count_words(read_lines(spark, args.folder))
        if args.watch:
            sys.stdout.write(f"Watching {args.folder}, stop with Ctrl+C\n")
            sys.stdout.flush()
            watch(counts, args.checkpoint, args.timeout)
        else:
            sys.stdout.write(format_report(count_once(spark, counts, args.checkpoint)))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
