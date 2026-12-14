from typing import TYPE_CHECKING

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

from pyspark_aws_projects.als_recommender.models import GridResult
from pyspark_aws_projects.als_recommender.rows import to_grid_results
from pyspark_aws_projects.als_recommender.schema import (
    MOVIE_ID,
    MOVIES_SCHEMA,
    PREDICTION,
    RATING,
    RATINGS_SCHEMA,
    USER_ID,
)
from pyspark_aws_projects.als_recommender.tuning import TRAIN_FRACTION, Tuning

if TYPE_CHECKING:
    from pyspark.ml.tuning import CrossValidatorModel
    from pyspark.sql import DataFrame, SparkSession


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
