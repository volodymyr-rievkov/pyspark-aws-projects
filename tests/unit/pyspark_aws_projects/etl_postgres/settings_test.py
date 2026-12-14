from pathlib import Path

import pytest

from pyspark_aws_projects.etl_postgres.settings import (
    DEFAULT_TABLE,
    DEFAULT_URL,
    DEFAULT_USER,
    PASSWORD_ENV,
    TABLE_ENV,
    URL_ENV,
    USER_ENV,
    load_settings,
)
from tests.shared.factories.etl_postgres import PostgresSettingsFactory

PASSWORD = PostgresSettingsFactory.build().password
ENV_EXAMPLE = Path(__file__).parents[4] / ".env.example"


def test_defaults_when_only_password_is_set() -> None:
    settings = load_settings({PASSWORD_ENV: PASSWORD})

    assert settings == PostgresSettingsFactory.build()


@pytest.mark.parametrize(("name", "field"), [(URL_ENV, "url"), (USER_ENV, "user"), (TABLE_ENV, "table")])
def test_set_values_are_used(name: str, field: str) -> None:
    settings = load_settings({PASSWORD_ENV: PASSWORD, name: "custom"})

    assert settings == PostgresSettingsFactory.build(**{field: "custom"})


@pytest.mark.parametrize("name", [URL_ENV, USER_ENV, TABLE_ENV])
def test_empty_values_fall_back_to_defaults(name: str) -> None:
    settings = load_settings({PASSWORD_ENV: PASSWORD, name: ""})

    assert settings == PostgresSettingsFactory.build()


@pytest.mark.parametrize("environ", [{}, {PASSWORD_ENV: ""}])
def test_missing_or_empty_password_raises(environ: dict[str, str]) -> None:
    with pytest.raises(ValueError, match=rf"^{PASSWORD_ENV} is not set$"):
        load_settings(environ)


def test_repr_hides_password() -> None:
    assert PASSWORD not in repr(PostgresSettingsFactory.build())


def test_env_example_is_in_sync_with_settings() -> None:
    lines = [line for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]
    values = dict(line.split("=", 1) for line in lines)

    assert set(values) == {URL_ENV, USER_ENV, PASSWORD_ENV, TABLE_ENV}
    assert (values[URL_ENV], values[USER_ENV], values[TABLE_ENV]) == (DEFAULT_URL, DEFAULT_USER, DEFAULT_TABLE)
