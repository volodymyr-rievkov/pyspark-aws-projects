from dataclasses import dataclass
from typing import TYPE_CHECKING

from pyspark.sql import functions as sf

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import DataFrame, Row

VALUE = "value"  # the text source's only column: one line
WORD = "word"
COUNT = "count"  # the column name groupBy().count() produces
WORD_SEPARATOR = r"\s+"  # regex for sf.split


@dataclass(frozen=True, slots=True)
class WordCount:
    word: str
    count: int


def count_words(lines: "DataFrame") -> "DataFrame":
    """Split lines into words and count each word."""
    words = lines.select(sf.explode(sf.split(sf.col(VALUE), WORD_SEPARATOR)).alias(WORD))
    return words.filter(sf.col(WORD) != "").groupBy(WORD).count()


def to_word_counts(rows: "Sequence[Row]") -> list[WordCount]:
    """Convert count rows to WordCounts sorted by count descending, then word ascending."""
    return sorted((WordCount(row[WORD], row[COUNT]) for row in rows), key=lambda item: (-item.count, item.word))
