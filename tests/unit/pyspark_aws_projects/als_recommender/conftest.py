from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.als_recommender import pipeline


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
