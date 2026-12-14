from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.als_recommender import __main__ as cli
from pyspark_aws_projects.als_recommender import pipeline
from tests.shared.constants import ALS_SAMPLE_REPORT


@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock:
    """A MagicMock standing in for a DataFrame."""
    return cast("MagicMock", mocker.MagicMock(name="frame"))


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    """Patch the functions module (sf) used by pipeline, which needs no Spark."""
    return cast("MagicMock", mocker.patch.object(pipeline, "sf"))


@pytest.fixture
def ml(mocker: MockerFixture) -> SimpleNamespace:
    """Patch the MLlib classes pipeline instantiates; their constructors need a SparkContext."""
    return SimpleNamespace(
        als=mocker.patch.object(pipeline, "ALS"),
        evaluator=mocker.patch.object(pipeline, "RegressionEvaluator"),
        grid=mocker.patch.object(pipeline, "ParamGridBuilder"),
        cv=mocker.patch.object(pipeline, "CrossValidator"),
    )


@pytest.fixture
def csv_paths(tmp_path: Path) -> tuple[Path, Path]:
    """Empty ratings and movies files, so the CLI's existence check passes."""
    ratings = tmp_path / "ratings.csv"
    movies = tmp_path / "movies.csv"
    ratings.write_text("", encoding="utf-8")
    movies.write_text("", encoding="utf-8")
    return ratings, movies


@pytest.fixture
def spark_mocks(mocker: MockerFixture) -> SimpleNamespace:
    """Patch Spark and the pipeline steps the CLI calls; run_pipeline returns the sample report."""
    mocks = SimpleNamespace(
        create=mocker.patch.object(cli, "create_spark_session"),
        load_ratings=mocker.patch.object(cli, "load_ratings"),
        load_movies=mocker.patch.object(cli, "load_movies"),
        run=mocker.patch.object(cli, "run_pipeline"),
        save=mocker.patch.object(cli, "save_recommendations"),
    )
    mocks.run.return_value = (ALS_SAMPLE_REPORT, mocks.run)
    return mocks
