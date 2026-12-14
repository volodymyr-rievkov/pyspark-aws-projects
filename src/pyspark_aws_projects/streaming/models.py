from dataclasses import dataclass

from pyspark_aws_projects.common.words import WordCount


@dataclass(frozen=True, slots=True)
class WordCountReport:
    lines_read: int  # lines read by this run (0 when nothing new arrived)
    counts: list[WordCount]  # sorted by count desc, then word asc
