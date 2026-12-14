from dataclasses import replace
from typing import Any

from pyspark_aws_projects.etl_postgres.models import WordSummary
from pyspark_aws_projects.etl_postgres.settings import DEFAULT_TABLE, DEFAULT_URL, DEFAULT_USER, PostgresSettings
from tests.shared.factories.words import WordCountFactory

_SUMMARY = WordSummary(
    lines_read=4,
    total_words=6,
    distinct_words=4,
    top=[
        WordCountFactory.build(word="cat", count=2),
        WordCountFactory.build(word="the", count=2),
        WordCountFactory.build(word="The", count=1),
    ],
)
_SETTINGS = PostgresSettings(
    url=DEFAULT_URL,
    user=DEFAULT_USER,
    password="secret",  # noqa: S106
    table=DEFAULT_TABLE,
)


class PostgresSettingsFactory:
    @staticmethod
    def build(**overrides: Any) -> PostgresSettings:
        return replace(_SETTINGS, **overrides)


class WordSummaryFactory:
    @staticmethod
    def build(**overrides: Any) -> WordSummary:
        return replace(_SUMMARY, **overrides)
