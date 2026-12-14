from collections.abc import Callable, Mapping
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.stream import count_once, read_lines
from tests.shared.constants import STREAMING_REFERENCE_COUNTS

REFERENCE_FILE = Path(__file__).resolve().parents[2] / "data" / "streaming" / "WordData.txt"

pytestmark = [
    pytest.mark.skipif(not REFERENCE_FILE.is_file(), reason="data/streaming/WordData.txt not found"),
    pytest.mark.usefixtures("local_writes"),
]


def test_count_once_matches_the_course_reference_counts(
    streaming_spark: SparkSession, text_folder: Callable[[Mapping[str, bytes]], Path]
) -> None:
    folder = text_folder({REFERENCE_FILE.name: REFERENCE_FILE.read_bytes()})

    report = count_once(streaming_spark, count_words(read_lines(streaming_spark, str(folder))), None)

    assert report == WordCountReport(55, STREAMING_REFERENCE_COUNTS)
