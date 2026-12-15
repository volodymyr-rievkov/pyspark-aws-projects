import os
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from pyspark_aws_projects.etl_postgres.report import format_report
from pyspark_aws_projects.etl_postgres.settings import (
    PASSWORD_ENV,
    TABLE_ENV,
    URL_ENV,
    USER_ENV,
    PostgresSettings,
)
from tests.shared.constants import ETL_SAMPLE_TEXT
from tests.shared.factories.etl_postgres import WordSummaryFactory
from tests.shared.factories.words import WordCountFactory
from tests.shared.subprocess_output import clean_stdout

MODULE = "pyspark_aws_projects.etl_postgres"
TIMEOUT_SECONDS = 300
# Spark log lines the bundled log4j config must hide (the shutdown one shows up on Windows only).
LOG_NOISE = ("ShutdownHookManager", "log4j profile", "Setting default log level")
SAMPLE_TOP = [
    WordCountFactory.build(word="cat", count=2),
    WordCountFactory.build(word="the", count=2),
    WordCountFactory.build(word="The", count=1),
    WordCountFactory.build(word="dog", count=1),
]
SAMPLE_ROWS = 4
APPENDED_ROWS = 8


def _env(settings: PostgresSettings) -> dict[str, str]:
    values = asdict(settings)
    names = {URL_ENV: "url", USER_ENV: "user", PASSWORD_ENV: "password", TABLE_ENV: "table"}
    return {**os.environ, **{env_name: values[field] for env_name, field in names.items()}}


def _run_cli(env: Mapping[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
        env=dict(env),
    )


def _row_count(postgres: psycopg.Connection[tuple[Any, ...]], settings: PostgresSettings) -> int:
    query = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(*settings.table.split(".")))
    row = postgres.execute(query).fetchone()
    assert row is not None
    return int(row[0])


def test_cli_overwrites_then_appends_and_prints_the_report(
    postgres: psycopg.Connection[tuple[Any, ...]], pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]
) -> None:
    path = text_file(ETL_SAMPLE_TEXT)
    env = _env(pg_settings)

    first = _run_cli(env, str(path))

    assert first.returncode == 0, first.stderr
    assert clean_stdout(first.stdout) == format_report(
        WordSummaryFactory.build(top=SAMPLE_TOP), pg_settings.table, "overwrite"
    )
    assert "Traceback" not in first.stderr
    assert [noise for noise in LOG_NOISE if noise in first.stderr] == []
    assert _row_count(postgres, pg_settings) == SAMPLE_ROWS

    second = _run_cli(env, str(path), "--mode", "append", "--top", "1")

    assert second.returncode == 0, second.stderr
    assert clean_stdout(second.stdout) == format_report(
        WordSummaryFactory.build(top=SAMPLE_TOP[:1]), pg_settings.table, "append"
    )
    assert _row_count(postgres, pg_settings) == APPENDED_ROWS


def test_cli_reports_a_missing_password(pg_settings: PostgresSettings, text_file: Callable[[bytes], Path]) -> None:
    env = {name: value for name, value in _env(pg_settings).items() if name != PASSWORD_ENV}

    result = _run_cli(env, str(text_file(ETL_SAMPLE_TEXT)))

    assert result.returncode == 1
    assert result.stderr == f"error: {PASSWORD_ENV} is not set\n"
    assert result.stdout == ""


def test_cli_reports_a_missing_file(pg_settings: PostgresSettings, tmp_path: Path) -> None:
    missing = tmp_path / "missing.txt"

    result = _run_cli(_env(pg_settings), str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input file not found: {missing}\n"
    assert result.stdout == ""
