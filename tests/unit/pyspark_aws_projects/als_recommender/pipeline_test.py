from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import numpy as np
from pytest_mock import MockerFixture

from pyspark_aws_projects.als_recommender import pipeline
from pyspark_aws_projects.als_recommender.pipeline import (
    build_als,
    build_evaluator,
    count_distinct,
    grid_results,
    load_movies,
    load_ratings,
    save_recommendations,
    score,
    split_ratings,
    top_recommendations,
    tune,
    with_titles,
)
from pyspark_aws_projects.als_recommender.schema import (
    MOVIE_ID,
    MOVIES_SCHEMA,
    PREDICTION,
    RATING,
    RATINGS_SCHEMA,
    RECOMMENDATION_COLUMNS,
    RECOMMENDATIONS,
    TITLE,
    USER_ID,
)
from pyspark_aws_projects.als_recommender.tuning import TRAIN_FRACTION
from tests.shared.constants import TEST_TUNING
from tests.shared.factories.als import GridResultFactory

if TYPE_CHECKING:
    from pyspark.ml.recommendation import ALSModel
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


def test_score_with_no_predictions_skips_the_evaluator(ml: SimpleNamespace, frame: MagicMock) -> None:
    model = MagicMock(name="model")
    predictions = model.transform.return_value.cache.return_value
    predictions.count.return_value = 0

    result = score(cast("ALSModel", model), cast("DataFrame", frame))

    assert result == (0, None)
    model.transform.assert_called_once_with(frame)
    ml.evaluator.assert_not_called()


def test_score_with_predictions_returns_the_evaluator_value_as_a_float(ml: SimpleNamespace, frame: MagicMock) -> None:
    model = MagicMock(name="model")
    predictions = model.transform.return_value.cache.return_value
    predictions.count.return_value = 3
    ml.evaluator.return_value.evaluate.return_value = np.float64(0.9)

    count, rmse = score(cast("ALSModel", model), cast("DataFrame", frame))

    ml.evaluator.return_value.evaluate.assert_called_once_with(predictions)
    assert count == 3
    assert type(rmse) is float
    assert rmse == 0.9


def test_top_recommendations_explodes_the_array_and_flattens_the_item(functions: MagicMock) -> None:
    model = MagicMock(name="model")
    exploded = model.recommendForAllUsers.return_value.select.return_value

    result = top_recommendations(cast("ALSModel", model), 5)

    model.recommendForAllUsers.assert_called_once_with(5)
    functions.explode.assert_called_once_with(RECOMMENDATIONS)
    model.recommendForAllUsers.return_value.select.assert_called_once_with(
        USER_ID, functions.explode.return_value.alias.return_value
    )
    functions.explode.return_value.alias.assert_called_once_with("item")
    functions.col.assert_any_call(f"item.{MOVIE_ID}")
    functions.col.assert_any_call(f"item.{RATING}")
    assert exploded.select.call_args.args[0] == USER_ID
    assert result is exploded.select.return_value


def test_with_titles_left_joins_the_titles_and_orders_the_result(functions: MagicMock, frame: MagicMock) -> None:
    movies = MagicMock(name="movies")
    joined = frame.join.return_value
    selected = joined.select.return_value

    result = with_titles(cast("DataFrame", frame), cast("DataFrame", movies))

    movies.select.assert_called_once_with(MOVIE_ID, TITLE)
    frame.join.assert_called_once_with(movies.select.return_value, MOVIE_ID, "left")
    joined.select.assert_called_once_with(*RECOMMENDATION_COLUMNS)
    selected.orderBy.assert_called_once_with(
        functions.col.return_value.asc.return_value,
        functions.col.return_value.desc.return_value,
        functions.col.return_value.asc.return_value,
    )
    assert [call.args for call in functions.col.call_args_list] == [(USER_ID,), (RATING,), (MOVIE_ID,)]
    assert result is selected.orderBy.return_value


def test_save_recommendations_writes_one_csv_with_header_and_escape(frame: MagicMock) -> None:
    writer = frame.coalesce.return_value.write

    save_recommendations(cast("DataFrame", frame), "out/recs")

    frame.coalesce.assert_called_once_with(1)
    writer.mode.assert_called_once_with("overwrite")
    writer.mode.return_value.option.assert_called_once_with("header", True)
    writer.mode.return_value.option.return_value.option.assert_called_once_with("escape", '"')
    writer.mode.return_value.option.return_value.option.return_value.csv.assert_called_once_with("out/recs")
