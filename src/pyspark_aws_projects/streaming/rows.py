from typing import TYPE_CHECKING

from pyspark_aws_projects.streaming.models import WordCount
from pyspark_aws_projects.streaming.schema import COUNT, WORD

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import Row


def to_word_counts(rows: "Sequence[Row]") -> list[WordCount]:
    """Convert count rows to WordCounts sorted by count descending, then word ascending."""
    return sorted((WordCount(row[WORD], row[COUNT]) for row in rows), key=lambda item: (-item.count, item.word))
