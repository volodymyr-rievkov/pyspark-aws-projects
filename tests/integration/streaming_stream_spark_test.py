from collections.abc import Callable, Mapping
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.stream import count_once, read_lines, watch
from tests.shared.constants import STREAMING_SAMPLE_COUNTS, STREAMING_SAMPLE_FILES
from tests.shared.factories.words import WordCountFactory

TextFolder = Callable[[Mapping[str, bytes]], Path]

pytestmark = pytest.mark.usefixtures("local_writes")


def _run_once(spark: SparkSession, folder: Path, checkpoint: Path | None = None) -> WordCountReport:
    counts = count_words(read_lines(spark, str(folder)))
    return count_once(spark, counts, None if checkpoint is None else str(checkpoint))


def test_count_once_counts_the_sample_folder(streaming_spark: SparkSession, text_folder: TextFolder) -> None:
    report = _run_once(streaming_spark, text_folder(STREAMING_SAMPLE_FILES))

    assert report == WordCountReport(5, STREAMING_SAMPLE_COUNTS)


def test_count_once_on_an_empty_folder_reads_nothing(streaming_spark: SparkSession, text_folder: TextFolder) -> None:
    assert _run_once(streaming_spark, text_folder({})) == WordCountReport(0, [])


def test_count_once_on_blank_lines_counts_the_lines_but_no_words(
    streaming_spark: SparkSession, text_folder: TextFolder
) -> None:
    assert _run_once(streaming_spark, text_folder({"blank.txt": b"\n\n"})) == WordCountReport(2, [])


def test_checkpoint_keeps_totals_and_reads_only_new_files(
    streaming_spark: SparkSession, text_folder: TextFolder, tmp_path: Path
) -> None:
    folder = text_folder(STREAMING_SAMPLE_FILES)
    checkpoint = tmp_path / "checkpoint"

    first = _run_once(streaming_spark, folder, checkpoint)
    second = _run_once(streaming_spark, folder, checkpoint)
    (folder / "d.txt").write_bytes(b"Mic\n")
    third = _run_once(streaming_spark, folder, checkpoint)

    assert first == WordCountReport(5, STREAMING_SAMPLE_COUNTS)
    assert second == WordCountReport(0, [])
    assert third == WordCountReport(1, [WordCountFactory.build(word="Mic", count=4), *STREAMING_SAMPLE_COUNTS[1:]])


def test_watch_returns_after_the_timeout_and_leaves_no_active_query(
    streaming_spark: SparkSession, text_folder: TextFolder
) -> None:
    counts = count_words(read_lines(streaming_spark, str(text_folder(STREAMING_SAMPLE_FILES))))

    watch(counts, None, timeout=3)

    assert streaming_spark.streams.active == []
