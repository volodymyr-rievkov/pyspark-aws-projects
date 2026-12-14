from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

from pyspark_aws_projects.streaming.schema import VALUE, WORD_SEPARATOR


def _split(spark: SparkSession, line: str) -> list[str]:
    frame = spark.createDataFrame([(line,)], [VALUE]).select(sf.split(sf.col(VALUE), WORD_SEPARATOR).alias("words"))
    return list(frame.collect()[0]["words"])


def test_separator_leaves_empty_first_token_for_leading_space(streaming_spark: SparkSession) -> None:
    assert _split(streaming_spark, "  Mic\tmic") == ["", "Mic", "mic"]


def test_separator_splits_plain_words(streaming_spark: SparkSession) -> None:
    assert _split(streaming_spark, "Bag Mic") == ["Bag", "Mic"]
