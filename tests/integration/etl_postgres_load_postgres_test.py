from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from py4j.protocol import Py4JJavaError  # type: ignore[import-untyped]
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.etl_postgres.pipeline import read_lines, save_counts
from pyspark_aws_projects.etl_postgres.settings import PostgresSettings
from tests.shared.constants import ETL_SAMPLE_TEXT

Postgres = psycopg.Connection[tuple[Any, ...]]

SAMPLE_ROWS = [("cat", 2), ("the", 2), ("The", 1), ("dog", 1)]
SAMPLE_COLUMNS = [("word", "text", "NO"), ("count", "bigint", "NO")]
APPENDED_TOTAL = 12
APPENDED_ROWS = 8


def _identifier(settings: PostgresSettings) -> sql.Identifier:
    return sql.Identifier(*settings.table.split("."))


def _table_rows(postgres: Postgres, settings: PostgresSettings) -> list[tuple[str, int]]:
    query = sql.SQL('SELECT word, "count" FROM {} ORDER BY "count" DESC, word ASC').format(_identifier(settings))
    return postgres.execute(query).fetchall()


def _save(spark: SparkSession, path: Path, settings: PostgresSettings, mode: str) -> None:
    save_counts(count_words(read_lines(spark, str(path))), settings, mode)


def test_overwrite_creates_the_table_with_the_expected_columns(
    spark: SparkSession, postgres: Postgres, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    _save(spark, text_file(ETL_SAMPLE_TEXT), pg_settings, "overwrite")

    schema, name = pg_settings.table.split(".")
    columns = postgres.execute(
        "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        [schema, name],
    ).fetchall()
    assert _table_rows(postgres, pg_settings) == SAMPLE_ROWS
    assert columns == SAMPLE_COLUMNS


def test_overwrite_keeps_the_table_object(
    spark: SparkSession, postgres: Postgres, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    path = text_file(ETL_SAMPLE_TEXT)
    _save(spark, path, pg_settings, "overwrite")
    postgres.execute(sql.SQL("COMMENT ON TABLE {} IS 'marker'").format(_identifier(pg_settings)))

    _save(spark, path, pg_settings, "overwrite")

    comment = postgres.execute(
        sql.SQL("SELECT obj_description(to_regclass({}), 'pg_class')").format(sql.Literal(pg_settings.table))
    ).fetchone()
    assert _table_rows(postgres, pg_settings) == SAMPLE_ROWS
    assert comment == ("marker",)


def test_append_twice_doubles_every_count(
    spark: SparkSession, postgres: Postgres, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    path = text_file(ETL_SAMPLE_TEXT)

    _save(spark, path, pg_settings, "append")
    _save(spark, path, pg_settings, "append")

    rows = _table_rows(postgres, pg_settings)
    assert len(rows) == APPENDED_ROWS
    assert sum(count for _, count in rows) == APPENDED_TOTAL


def test_overwrite_with_empty_counts_empties_a_filled_table(
    spark: SparkSession, postgres: Postgres, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    _save(spark, text_file(ETL_SAMPLE_TEXT), pg_settings, "overwrite")

    _save(spark, text_file(b""), pg_settings, "overwrite")

    assert _table_rows(postgres, pg_settings) == []


def test_wrong_password_fails_with_the_authentication_error(
    spark: SparkSession, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    settings = replace(pg_settings, password="wrong")  # noqa: S106

    with pytest.raises(Py4JJavaError) as error:
        _save(spark, text_file(ETL_SAMPLE_TEXT), settings, "overwrite")

    assert "password authentication failed" in str(error.value)


def test_missing_schema_fails_with_the_schema_error(
    spark: SparkSession, pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    settings = replace(pg_settings, table="nosuch.t")

    with pytest.raises(Py4JJavaError) as error:
        _save(spark, text_file(ETL_SAMPLE_TEXT), settings, "overwrite")

    assert 'schema "nosuch" does not exist' in str(error.value)
