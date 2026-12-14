from dataclasses import dataclass

from pyspark_aws_projects.common.words import WordCount


@dataclass(frozen=True, slots=True)
class WordSummary:
    lines_read: int
    total_words: int
    distinct_words: int  # = rows written to the table
    top: list[WordCount]  # sorted by count desc, then word asc; at most --top items
