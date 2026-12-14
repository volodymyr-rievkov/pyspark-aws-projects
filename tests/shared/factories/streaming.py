from dataclasses import asdict, replace
from typing import Any

from pyspark.sql import Row

from pyspark_aws_projects.streaming.models import WordCount

_WORD_COUNT = WordCount(word="Mic", count=1)


class WordCountFactory:
    @staticmethod
    def build(**overrides: Any) -> WordCount:
        return replace(_WORD_COUNT, **overrides)

    @staticmethod
    def build_row(**overrides: Any) -> Row:
        return Row(**asdict(WordCountFactory.build(**overrides)))
