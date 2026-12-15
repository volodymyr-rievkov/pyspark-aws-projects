from collections.abc import Callable
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

from pyspark_aws_projects.common.words import VALUE, WORD_SEPARATOR, count_words, to_word_counts
from tests.shared.constants import STREAMING_SAMPLE_COUNTS, STREAMING_SAMPLE_FILES


def _split(spark: SparkSession, line: str) -> list[str]:
    frame = spark.createDataFrame([(line,)], [VALUE]).select(sf.split(sf.col(VALUE), WORD_SEPARATOR).alias("words"))
    return list(frame.collect()[0]["words"])


def test_separator_leaves_empty_first_token_for_leading_space(spark: SparkSession) -> None:
    assert _split(spark, "  Mic\tmic") == ["", "Mic", "mic"]


def test_separator_splits_plain_words(spark: SparkSession) -> None:
    assert _split(spark, "Bag Mic") == ["Bag", "Mic"]


def test_count_words_then_to_word_counts_gives_sorted_counts(
    spark: SparkSession, text_file: Callable[[bytes], Path]
) -> None:
    path = text_file(STREAMING_SAMPLE_FILES["a.txt"] + STREAMING_SAMPLE_FILES["b.txt"])

    counts = count_words(spark.read.text(str(path)))

    assert to_word_counts(counts.collect()) == STREAMING_SAMPLE_COUNTS
