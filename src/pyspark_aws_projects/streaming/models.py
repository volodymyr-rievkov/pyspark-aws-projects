from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WordCount:
    word: str
    count: int


@dataclass(frozen=True, slots=True)
class WordCountReport:
    lines_read: int  # lines read by this run (0 when nothing new arrived)
    counts: list[WordCount]  # sorted by count desc, then word asc
