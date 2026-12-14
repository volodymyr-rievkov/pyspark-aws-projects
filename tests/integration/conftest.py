import os
import sys
from collections.abc import Callable, Iterator, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.als_recommender.schema import MOVIES_HEADER, RATINGS_HEADER
from pyspark_aws_projects.common.spark_session import create_spark_session
from pyspark_aws_projects.employee_df.schema import HEADER
from tests.shared.constants import ALS_SAMPLE_MOVIES, ALS_SAMPLE_RATINGS
from tests.shared.factories.als import MovieFactory, RatingFactory


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = create_spark_session(
        "tests",
        master="local[1]",
        config={
            "spark.ui.enabled": "false",
            "spark.python.use.daemon": "false",
            "spark.default.parallelism": "1",
        },
    )
    yield session
    session.stop()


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


@pytest.fixture
def als_csvs(tmp_path: Path) -> Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]:
    """Write RATINGS_HEADER + rating lines and MOVIES_HEADER + movie lines; return (ratings, movies) paths."""

    def write(rating_lines: Sequence[str], movie_lines: Sequence[str]) -> tuple[Path, Path]:
        ratings, movies = tmp_path / "ratings.csv", tmp_path / "movies.csv"
        ratings.write_text("\n".join([RATINGS_HEADER, *rating_lines]) + "\n", encoding="utf-8")
        movies.write_text("\n".join([MOVIES_HEADER, *movie_lines]) + "\n", encoding="utf-8")
        return ratings, movies

    return write


@pytest.fixture
def als_sample(
    als_csvs: Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]],
) -> tuple[Path, Path]:
    """The SPEC integration sample written as CSVs: (ratings, movies) paths."""
    return als_csvs(
        [RatingFactory.build_line(**asdict(rating)) for rating in ALS_SAMPLE_RATINGS],
        [MovieFactory.build_line(**asdict(movie)) for movie in ALS_SAMPLE_MOVIES],
    )
