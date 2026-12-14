from dataclasses import replace
from typing import Any

from pyspark_aws_projects.etl_postgres.settings import DEFAULT_TABLE, DEFAULT_URL, DEFAULT_USER, PostgresSettings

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
