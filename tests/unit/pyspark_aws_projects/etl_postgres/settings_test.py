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
from tests.shared.env_example import read_env_example
from tests.shared.factories.etl_postgres import PostgresSettingsFactory

PASSWORD = PostgresSettingsFactory.build().password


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


def test_env_example_etl_entries_match_the_settings() -> None:
    values = {name: value for name, value in read_env_example().items() if name.startswith("ETL_POSTGRES_")}

    assert set(values) == {URL_ENV, USER_ENV, PASSWORD_ENV, TABLE_ENV}
    assert (values[URL_ENV], values[USER_ENV], values[TABLE_ENV]) == (DEFAULT_URL, DEFAULT_USER, DEFAULT_TABLE)
