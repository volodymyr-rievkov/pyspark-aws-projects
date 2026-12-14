from typing import Any

import psycopg

from pyspark_aws_projects.etl_postgres.settings import PASSWORD_ENV, load_settings
from tests.integration.conftest import COMPOSE_PASSWORD


def test_default_table_schema_exists(postgres: psycopg.Connection[tuple[Any, ...]]) -> None:
    settings = load_settings({PASSWORD_ENV: COMPOSE_PASSWORD})
    schema = settings.table.split(".")[0]

    row = postgres.execute("SELECT count(*) FROM information_schema.schemata WHERE schema_name = %s", [schema])

    assert row.fetchone() == (1,)


def test_default_url_points_at_connected_database(postgres: psycopg.Connection[tuple[Any, ...]]) -> None:
    settings = load_settings({PASSWORD_ENV: COMPOSE_PASSWORD})

    database = postgres.execute("SELECT current_database()").fetchone()

    assert database is not None
    assert settings.url.endswith("/" + database[0])
