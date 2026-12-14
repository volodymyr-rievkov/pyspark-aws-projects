from typing import TYPE_CHECKING, cast

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import functions as sf

from pyspark_aws_projects.als_recommender.models import GridResult, RecommenderReport
from pyspark_aws_projects.als_recommender.rows import to_grid_results, to_recommendations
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
from pyspark_aws_projects.als_recommender.tuning import TOP_K, TRAIN_FRACTION, Tuning, best_result, require_ratings

if TYPE_CHECKING:
    from pyspark.ml.recommendation import ALSModel
    from pyspark.ml.tuning import CrossValidatorModel
    from pyspark.sql import DataFrame, SparkSession

_ITEM = "item"


def load_ratings(spark: "SparkSession", path: str) -> "DataFrame":
    """Read the ratings CSV with the explicit schema, failing on malformed rows."""
    return spark.read.schema(RATINGS_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(path)  # noqa: FBT003


def load_movies(spark: "SparkSession", path: str) -> "DataFrame":
    """Read the movies CSV with the explicit schema; quotes inside titles are escaped as doubled quotes."""
    reader = spark.read.schema(MOVIES_SCHEMA).option("header", True).option("mode", "FAILFAST")  # noqa: FBT003
    return reader.option("escape", '"').csv(path)


def count_distinct(frame: "DataFrame", column: str) -> int:
    """Number of distinct values in a column."""
    return frame.select(column).distinct().count()


def split_ratings(ratings: "DataFrame", seed: int) -> tuple["DataFrame", "DataFrame"]:
    """Seeded train/test split."""
    train, test = ratings.randomSplit([TRAIN_FRACTION, 1 - TRAIN_FRACTION], seed=seed)
    return train, test


def build_als(seed: int, blocks: int) -> ALS:
    """The explicit-feedback ALS estimator."""
    return ALS(
        userCol=USER_ID,
        itemCol=MOVIE_ID,
        ratingCol=RATING,
        nonnegative=True,
        implicitPrefs=False,
        coldStartStrategy="drop",
        seed=seed,
        numUserBlocks=blocks,
        numItemBlocks=blocks,
    )


def build_evaluator() -> RegressionEvaluator:
    """RMSE of the predicted rating against the real one."""
    return RegressionEvaluator(metricName="rmse", labelCol=RATING, predictionCol=PREDICTION)


def tune(train: "DataFrame", tuning: Tuning, seed: int) -> "CrossValidatorModel":
    """Cross-validate the ALS grid on the training split."""
    als = build_als(seed, tuning.blocks)
    grid = (
        ParamGridBuilder().addGrid(als.rank, list(tuning.ranks)).addGrid(als.regParam, list(tuning.reg_params)).build()
    )
    validator = CrossValidator(
        estimator=als, estimatorParamMaps=grid, evaluator=build_evaluator(), numFolds=tuning.folds, seed=seed
    )
    return validator.fit(train)


def grid_results(cv_model: "CrossValidatorModel") -> list[GridResult]:
    """The average RMSE of every grid point, in grid order."""
    return to_grid_results(cv_model.getEstimatorParamMaps(), cv_model.avgMetrics)


def score(model: "ALSModel", test: "DataFrame") -> tuple[int, float | None]:
    """Count the test rows that got a prediction and their RMSE (None when there are none)."""
    predictions = model.transform(test).cache()
    count = predictions.count()
    return count, (None if count == 0 else float(build_evaluator().evaluate(predictions)))


def top_recommendations(model: "ALSModel", k: int) -> "DataFrame":
    """The top k movies per user, one row each."""
    return (
        model.recommendForAllUsers(k)
        .select(USER_ID, sf.explode(RECOMMENDATIONS).alias(_ITEM))
        .select(USER_ID, sf.col(f"{_ITEM}.{MOVIE_ID}").alias(MOVIE_ID), sf.col(f"{_ITEM}.{RATING}").alias(RATING))
    )


def with_titles(recommendations: "DataFrame", movies: "DataFrame") -> "DataFrame":
    """Add the movie title (null when unknown) and sort by user, rating desc, movie."""
    return (
        recommendations.join(movies.select(MOVIE_ID, TITLE), MOVIE_ID, "left")
        .select(*RECOMMENDATION_COLUMNS)
        .orderBy(sf.col(USER_ID).asc(), sf.col(RATING).desc(), sf.col(MOVIE_ID).asc())
    )


def save_recommendations(recommendations: "DataFrame", path: str) -> None:
    """Write all recommendations as one CSV file, overwriting the directory."""
    writer = recommendations.coalesce(1).write.mode("overwrite").option("header", True)  # noqa: FBT003
    writer.option("escape", '"').csv(path)


def _report(
    ratings: "DataFrame", total: int, movies: "DataFrame", tuning: Tuning, seed: int
) -> tuple[RecommenderReport, "DataFrame"]:
    """Split, tune, score and recommend on cached ratings."""
    train, test = split_ratings(ratings, seed)
    cv_model = tune(train, tuning, seed)
    grid = grid_results(cv_model)
    model = cast("ALSModel", cv_model.bestModel)
    test_predictions, test_rmse = score(model, test)
    frame = with_titles(top_recommendations(model, TOP_K), movies).cache()
    report = RecommenderReport(
        ratings=total,
        users=count_distinct(ratings, USER_ID),
        movies=count_distinct(ratings, MOVIE_ID),
        seed=seed,
        train_ratings=train.count(),
        test_ratings=test.count(),
        folds=tuning.folds,
        grid=grid,
        best=best_result(grid),
        test_predictions=test_predictions,
        test_rmse=test_rmse,
        recommendations=to_recommendations(frame.collect()),
    )
    return report, frame


def run_pipeline(
    ratings: "DataFrame", movies: "DataFrame", tuning: Tuning, seed: int
) -> tuple[RecommenderReport, "DataFrame"]:
    """Train, evaluate and recommend; also returns the titled recommendations frame for saving."""
    ratings = ratings.cache()
    total = ratings.count()
    require_ratings(total)
    return _report(ratings, total, movies, tuning, seed)
