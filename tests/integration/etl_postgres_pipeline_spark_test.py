from collections.abc import Callable
from pathlib import Path

from pyspark.sql import SparkSession

from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.etl_postgres.models import WordSummary
from pyspark_aws_projects.etl_postgres.pipeline import read_lines, summarize
from tests.shared.constants import ETL_SAMPLE_SUMMARY, ETL_SAMPLE_TEXT
from tests.shared.factories.words import WordCountFactory

TOP = 3
LARGE_TOP = 10


def _summarize(spark: SparkSession, path: Path, top: int) -> WordSummary:
    lines = read_lines(spark, str(path))
    return summarize(lines, count_words(lines), top)


def test_summarize_sample_text(spark: SparkSession, text_file: Callable[[bytes], Path]) -> None:
    assert _summarize(spark, text_file(ETL_SAMPLE_TEXT), TOP) == ETL_SAMPLE_SUMMARY


def test_summarize_empty_file(spark: SparkSession, text_file: Callable[[bytes], Path]) -> None:
    assert _summarize(spark, text_file(b""), TOP) == WordSummary(0, 0, 0, [])


def test_summarize_blank_lines_only(spark: SparkSession, text_file: Callable[[bytes], Path]) -> None:
    assert _summarize(spark, text_file(b"\n\n"), TOP) == WordSummary(2, 0, 0, [])


def test_summarize_top_larger_than_distinct_returns_all_words(
    spark: SparkSession, text_file: Callable[[bytes], Path]
) -> None:
    summary = _summarize(spark, text_file(ETL_SAMPLE_TEXT), LARGE_TOP)

    assert summary.top == [
        *ETL_SAMPLE_SUMMARY.top,
        WordCountFactory.build(word="dog", count=1),
    ]
