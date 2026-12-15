from collections.abc import Mapping
from dataclasses import dataclass, field

URL_ENV = "ETL_POSTGRES_URL"
USER_ENV = "ETL_POSTGRES_USER"
PASSWORD_ENV = "ETL_POSTGRES_PASSWORD"  # noqa: S105
TABLE_ENV = "ETL_POSTGRES_TABLE"
DEFAULT_URL = "jdbc:postgresql://localhost:5432/etl"
DEFAULT_USER = "etl"
DEFAULT_TABLE = "etl.word_counts"


@dataclass(frozen=True, slots=True)
class PostgresSettings:
    url: str
    user: str
    password: str = field(repr=False)
    table: str


def load_settings(environ: Mapping[str, str]) -> PostgresSettings:
    """Read the connection settings; an empty value counts as unset, and the password is required."""
    password = environ.get(PASSWORD_ENV)
    if not password:
        raise ValueError(f"{PASSWORD_ENV} is not set")  # noqa: TRY003
    return PostgresSettings(
        url=environ.get(URL_ENV) or DEFAULT_URL,
        user=environ.get(USER_ENV) or DEFAULT_USER,
        password=password,
        table=environ.get(TABLE_ENV) or DEFAULT_TABLE,
    )
