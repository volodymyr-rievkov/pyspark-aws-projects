from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

from pytest_mock import MockerFixture

from pyspark_aws_projects.als_recommender import pipeline
from pyspark_aws_projects.als_recommender.pipeline import (
    build_als,
    build_evaluator,
    count_distinct,
    grid_results,
    load_movies,
    load_ratings,
    split_ratings,
    tune,
)
from pyspark_aws_projects.als_recommender.schema import (
    MOVIE_ID,
    MOVIES_SCHEMA,
    PREDICTION,
    RATING,
    RATINGS_SCHEMA,
    USER_ID,
)
from pyspark_aws_projects.als_recommender.tuning import TRAIN_FRACTION
from tests.shared.constants import TEST_TUNING
from tests.shared.factories.als import GridResultFactory

if TYPE_CHECKING:
    from pyspark.ml.tuning import CrossValidatorModel
    from pyspark.sql import DataFrame, SparkSession


def test_load_ratings_chains_the_reader_and_returns_the_result() -> None:
    spark = MagicMock(name="spark")
    reader = spark.read.schema.return_value.option.return_value.option.return_value

    result = load_ratings(cast("SparkSession", spark), "in.csv")

    spark.read.schema.assert_called_once_with(RATINGS_SCHEMA)
    spark.read.schema.return_value.option.assert_called_once_with("header", True)
    spark.read.schema.return_value.option.return_value.option.assert_called_once_with("mode", "FAILFAST")
    reader.csv.assert_called_once_with("in.csv")
    assert result is reader.csv.return_value


def test_load_movies_chains_the_reader_with_the_quote_escape() -> None:
    spark = MagicMock(name="spark")
    reader = spark.read.schema.return_value.option.return_value.option.return_value.option.return_value

    result = load_movies(cast("SparkSession", spark), "movies.csv")

    spark.read.schema.assert_called_once_with(MOVIES_SCHEMA)
    spark.read.schema.return_value.option.assert_called_once_with("header", True)
    spark.read.schema.return_value.option.return_value.option.assert_called_once_with("mode", "FAILFAST")
    spark.read.schema.return_value.option.return_value.option.return_value.option.assert_called_once_with("escape", '"')
    reader.csv.assert_called_once_with("movies.csv")
    assert result is reader.csv.return_value


def test_count_distinct_selects_the_column_and_counts_distinct_rows(frame: MagicMock) -> None:
    frame.select.return_value.distinct.return_value.count.return_value = 6

    assert count_distinct(cast("DataFrame", frame), USER_ID) == 6
    frame.select.assert_called_once_with(USER_ID)


def test_split_ratings_splits_with_the_seed_and_returns_both_parts(frame: MagicMock) -> None:
    frame.randomSplit.return_value = [MagicMock(name="train"), MagicMock(name="test")]

    train, test = split_ratings(cast("DataFrame", frame), 7)

    frame.randomSplit.assert_called_once_with([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed=7)
    assert train is frame.randomSplit.return_value[0]
    assert test is frame.randomSplit.return_value[1]


def test_build_als_passes_every_keyword(ml: SimpleNamespace) -> None:
    result = build_als(seed=7, blocks=3)

    ml.als.assert_called_once_with(
        userCol=USER_ID,
        itemCol=MOVIE_ID,
        ratingCol=RATING,
        nonnegative=True,
        implicitPrefs=False,
        coldStartStrategy="drop",
        seed=7,
        numUserBlocks=3,
        numItemBlocks=3,
    )
    assert result is ml.als.return_value


def test_build_evaluator_uses_rmse_on_rating_and_prediction(ml: SimpleNamespace) -> None:
    result = build_evaluator()

    ml.evaluator.assert_called_once_with(metricName="rmse", labelCol=RATING, predictionCol=PREDICTION)
    assert result is ml.evaluator.return_value


def test_tune_builds_the_grid_and_fits_the_cross_validator(ml: SimpleNamespace, frame: MagicMock) -> None:
    als = ml.als.return_value
    builder = ml.grid.return_value
    builder.addGrid.return_value = builder

    result = tune(cast("DataFrame", frame), TEST_TUNING, 7)

    assert builder.addGrid.call_args_list[0].args == (als.rank, list(TEST_TUNING.ranks))
    assert builder.addGrid.call_args_list[1].args == (als.regParam, list(TEST_TUNING.reg_params))
    ml.cv.assert_called_once_with(
        estimator=als,
        estimatorParamMaps=builder.build.return_value,
        evaluator=ml.evaluator.return_value,
        numFolds=TEST_TUNING.folds,
        seed=7,
    )
    ml.cv.return_value.fit.assert_called_once_with(frame)
    assert result is ml.cv.return_value.fit.return_value


def test_tune_passes_the_block_count_to_als(ml: SimpleNamespace, frame: MagicMock) -> None:
    tune(cast("DataFrame", frame), TEST_TUNING, 7)

    assert ml.als.call_args.kwargs["numUserBlocks"] == TEST_TUNING.blocks


def test_grid_results_converts_the_param_maps_and_metrics(mocker: MockerFixture) -> None:
    cv_model = MagicMock(name="cv_model")
    expected = [GridResultFactory.build()]
    to_grid = mocker.patch.object(pipeline, "to_grid_results", return_value=expected)

    result = grid_results(cast("CrossValidatorModel", cv_model))

    to_grid.assert_called_once_with(cv_model.getEstimatorParamMaps.return_value, cv_model.avgMetrics)
    assert result is expected
