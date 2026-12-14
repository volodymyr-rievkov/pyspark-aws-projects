from typing import TYPE_CHECKING

from pyspark.sql import functions as sf

from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.rows import to_word_counts
from pyspark_aws_projects.streaming.schema import COUNT, VALUE, WORD, WORD_SEPARATOR

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.readwriter import DataStreamWriter

MEMORY_TABLE = "word_counts"  # memory sink query name, dropped after each once run
OUTPUT_MODE = "complete"
WATCH_TRIGGER = "1 second"
SPARK_CONFIG = {"spark.sql.shuffle.partitions": "1"}


def read_lines(spark: "SparkSession", folder: str) -> "DataFrame":
    """Stream the text files of a folder, one row per line."""
    return spark.readStream.text(folder)


def count_words(lines: "DataFrame") -> "DataFrame":
    """Split lines into words and count each word."""
    words = lines.select(sf.explode(sf.split(sf.col(VALUE), WORD_SEPARATOR)).alias(WORD))
    return words.filter(sf.col(WORD) != "").groupBy(WORD).count()


def count_once(spark: "SparkSession", counts: "DataFrame", checkpoint: str | None) -> WordCountReport:
    """Count everything in the folder now (or new since the checkpoint), then stop."""
    query = (
        _complete_writer(counts, checkpoint).format("memory").queryName(MEMORY_TABLE).trigger(availableNow=True).start()
    )
    query.awaitTermination()
    try:
        rows = spark.table(MEMORY_TABLE).collect()
    finally:
        spark.catalog.dropTempView(MEMORY_TABLE)
    return WordCountReport(
        lines_read=sum(progress.numInputRows for progress in query.recentProgress),
        counts=to_word_counts(rows),
    )


def watch(counts: "DataFrame", checkpoint: str | None, timeout: int | None) -> None:
    """Print the sorted counts to the console each batch until the timeout (None: forever)."""
    ordered = counts.orderBy(sf.col(COUNT).desc(), sf.col(WORD).asc())
    query = (
        _complete_writer(ordered, checkpoint)
        .format("console")
        .option("truncate", False)  # noqa: FBT003
        .trigger(processingTime=WATCH_TRIGGER)
        .start()
    )
    try:
        query.awaitTermination(timeout)
    finally:
        query.stop()


def _complete_writer(counts: "DataFrame", checkpoint: str | None) -> "DataStreamWriter":
    writer = counts.writeStream.outputMode(OUTPUT_MODE)
    return writer if checkpoint is None else writer.option("checkpointLocation", checkpoint)
