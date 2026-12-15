import os
import sys
import urllib.request
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import asdict
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.error import URLError

import boto3
import psycopg
import pytest
from psycopg import sql
from pyspark.sql import SparkSession

from pyspark_aws_projects.als_recommender.models import RecommenderReport
from pyspark_aws_projects.als_recommender.pipeline import load_movies, load_ratings, run_pipeline
from pyspark_aws_projects.als_recommender.schema import MOVIES_HEADER, RATINGS_HEADER
from pyspark_aws_projects.als_recommender.tuning import DEFAULT_SEED
from pyspark_aws_projects.cdc.settings import CdcSettings
from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.employee_df.schema import HEADER
from pyspark_aws_projects.etl_postgres.pipeline import SPARK_CONFIG as JDBC_SPARK_CONFIG
from pyspark_aws_projects.etl_postgres.settings import PASSWORD_ENV, TABLE_ENV, PostgresSettings, load_settings
from pyspark_aws_projects.streaming.stream import SPARK_CONFIG
from tests.shared.constants import ALS_SAMPLE_MOVIES, ALS_SAMPLE_RATINGS, MOTO_ENDPOINT, MOTO_ENV, TEST_TUNING
from tests.shared.factories.als import MovieFactory, RatingFactory
from tests.shared.factories.cdc import CdcSettingsFactory
from tests.shared.spark_startup import start_session, startup_config

if TYPE_CHECKING:
    from mypy_boto3_glue import GlueClient
    from mypy_boto3_s3 import S3Client
    from pytest_mock import MockerFixture

COMPOSE_PASSWORD = "etl"  # noqa: S105  (matches docker-compose.test.yaml)
POSTGRES_CONNINFO = f"host=localhost port=5432 dbname=etl user=etl password={COMPOSE_PASSWORD}"
MOTO_API = f"{MOTO_ENDPOINT}/moto-api/"
# Spark config a project's integration tests need at start-up (e.g. extra packages), keyed by project.
STARTUP_CONFIGS = {"etl_postgres": JDBC_SPARK_CONFIG}


@pytest.fixture(scope="session")
def postgres() -> Iterator[psycopg.Connection[tuple[Any, ...]]]:
    """An autocommit connection to the compose Postgres; fails (never skips) when it isn't running."""
    try:
        connection = psycopg.connect(POSTGRES_CONNINFO, autocommit=True, connect_timeout=5)
    except psycopg.OperationalError:
        pytest.fail(
            "Postgres is not reachable at localhost:5432. Start it with: "
            "docker compose -f docker-compose.test.yaml up -d --wait",
            pytrace=False,
        )
    yield connection
    connection.close()


@pytest.fixture(scope="session")
def moto() -> Iterator[None]:
    """The compose moto server; fails (never skips) when it isn't running, resets its state at the end."""
    try:
        urllib.request.urlopen(MOTO_API, timeout=5)  # noqa: S310
    except URLError:
        pytest.fail(
            "moto is not reachable at localhost:5000. Start it with: "
            "docker compose -f docker-compose.test.yaml up -d --wait",
            pytrace=False,
        )
    yield
    urllib.request.urlopen(urllib.request.Request(f"{MOTO_API}reset", method="POST"), timeout=5)  # noqa: S310


@pytest.fixture
def aws_env(moto: None, mocker: "MockerFixture") -> None:
    """Point boto3 at moto through the environment."""
    mocker.patch.dict(os.environ, MOTO_ENV)


@pytest.fixture
def s3(aws_env: None) -> "S3Client":
    return boto3.client("s3")


@pytest.fixture
def glue(aws_env: None) -> "GlueClient":
    return boto3.client("glue")


@pytest.fixture
def buckets(s3: "S3Client") -> CdcSettings:
    """Settings with unique bucket names; only the temp bucket exists."""
    suffix = uuid.uuid4().hex[:8]
    settings = CdcSettingsFactory.build(temp_bucket=f"cdc-temp-{suffix}", final_bucket=f"cdc-final-{suffix}")
    s3.create_bucket(Bucket=settings.temp_bucket)
    return settings


@pytest.fixture(scope="session")
def spark(request: pytest.FixtureRequest) -> Iterator[SparkSession]:
    """One Spark session per run, with the start-up config of the projects whose tests were collected."""
    collected = [item.path for item in request.session.items]
    session = start_session(
        partial(create_spark_session, "tests", "local[1]"),
        {
            **startup_config(collected, STARTUP_CONFIGS),
            "spark.ui.enabled": "false",
            "spark.python.use.daemon": "false",
            "spark.default.parallelism": "1",
        },
    )
    yield session
    session.stop()


@pytest.fixture
def pg_settings(postgres: psycopg.Connection[tuple[Any, ...]]) -> Iterator[PostgresSettings]:
    """Settings for a fresh table etl.test_<8 hex chars>; the table is dropped afterwards."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    yield load_settings({PASSWORD_ENV: COMPOSE_PASSWORD, TABLE_ENV: f"etl.{name}"})
    postgres.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier("etl", name)))


@pytest.fixture
def text_file(tmp_path: Path) -> Callable[[bytes], Path]:
    """Write bytes to tmp_path/"input.txt" and return the path."""

    def write(content: bytes) -> Path:
        path = tmp_path / "input.txt"
        path.write_bytes(content)
        return path

    return write


@pytest.fixture
def employee_csv(tmp_path: Path) -> Callable[[Sequence[str]], Path]:
    """Write HEADER plus the given lines to a CSV in tmp_path and return its path."""

    def write(lines: Sequence[str]) -> Path:
        path = tmp_path / "employees.csv"
        path.write_text("\n".join([HEADER, *lines]) + "\n", encoding="utf-8")
        return path

    return write


@pytest.fixture
def local_writes() -> None:
    """Skip on Windows when HADOOP_HOME is unset: Spark can't write files there without winutils."""
    if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"):
        pytest.skip("HADOOP_HOME is not set; Spark cannot write files on Windows without winutils")


def _write_als_csvs(folder: Path, rating_lines: Sequence[str], movie_lines: Sequence[str]) -> tuple[Path, Path]:
    ratings, movies = folder / "ratings.csv", folder / "movies.csv"
    ratings.write_text("\n".join([RATINGS_HEADER, *rating_lines]) + "\n", encoding="utf-8")
    movies.write_text("\n".join([MOVIES_HEADER, *movie_lines]) + "\n", encoding="utf-8")
    return ratings, movies


def _write_als_sample(folder: Path) -> tuple[Path, Path]:
    return _write_als_csvs(
        folder,
        [RatingFactory.build_line(**asdict(rating)) for rating in ALS_SAMPLE_RATINGS],
        [MovieFactory.build_line(**asdict(movie)) for movie in ALS_SAMPLE_MOVIES],
    )


@pytest.fixture
def als_csvs(tmp_path: Path) -> Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]:
    """Write RATINGS_HEADER + rating lines and MOVIES_HEADER + movie lines; return (ratings, movies) paths."""
    return partial(_write_als_csvs, tmp_path)


@pytest.fixture
def als_sample(tmp_path: Path) -> tuple[Path, Path]:
    """The SPEC integration sample written as CSVs: (ratings, movies) paths."""
    return _write_als_sample(tmp_path)


@pytest.fixture(scope="module")
def als_sample_run(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> RecommenderReport:
    """One full pipeline run on the sample, shared by a module; every ALS fit costs seconds."""
    ratings, movies = _write_als_sample(tmp_path_factory.mktemp("als_sample"))
    report, _ = run_pipeline(
        load_ratings(spark, str(ratings)), load_movies(spark, str(movies)), TEST_TUNING, DEFAULT_SEED
    )
    return report


@pytest.fixture(scope="module")
def streaming_spark(spark: SparkSession) -> Iterator[SparkSession]:
    """The session spark with SPARK_CONFIG applied for a module, restored afterwards."""
    previous = {key: str(spark.conf.get(key)) for key in SPARK_CONFIG}
    for key, value in SPARK_CONFIG.items():
        spark.conf.set(key, value)
    yield spark
    for key, old in previous.items():
        spark.conf.set(key, old)


@pytest.fixture
def text_folder(tmp_path: Path) -> Callable[[Mapping[str, bytes]], Path]:
    """Write {relative name: bytes} under tmp_path/"in" (creating subfolders) and return that folder."""

    def write(files: Mapping[str, bytes]) -> Path:
        folder = tmp_path / "in"
        folder.mkdir(exist_ok=True)
        for name, content in files.items():
            target = folder / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        return folder

    return write
