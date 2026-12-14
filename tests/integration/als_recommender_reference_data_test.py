from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.als_recommender.pipeline import load_movies, load_ratings, run_pipeline
from tests.shared.constants import (
    ALS_REFERENCE_MOVIES,
    ALS_REFERENCE_RATINGS,
    ALS_REFERENCE_RECOMMENDATIONS,
    ALS_REFERENCE_TEST,
    ALS_REFERENCE_TEST_PREDICTIONS,
    ALS_REFERENCE_TEST_RMSE,
    ALS_REFERENCE_TRAIN,
    ALS_REFERENCE_USERS,
    REFERENCE_TUNING,
)

DATA_DIR = Path(__file__).resolve().parents[2] / "data"
RATINGS_FILE = DATA_DIR / "ratings.csv"
MOVIES_FILE = DATA_DIR / "movies.csv"

pytestmark = pytest.mark.skipif(
    not (RATINGS_FILE.is_file() and MOVIES_FILE.is_file()), reason="data/ratings.csv or data/movies.csv is not present"
)


def test_report_matches_reference_answers(spark: SparkSession) -> None:
    ratings, movies = load_ratings(spark, str(RATINGS_FILE)), load_movies(spark, str(MOVIES_FILE))

    report, _ = run_pipeline(ratings, movies, REFERENCE_TUNING, 42)

    assert (report.ratings, report.users, report.movies) == (
        ALS_REFERENCE_RATINGS,
        ALS_REFERENCE_USERS,
        ALS_REFERENCE_MOVIES,
    )
    assert (report.train_ratings, report.test_ratings) == (ALS_REFERENCE_TRAIN, ALS_REFERENCE_TEST)
    assert report.test_predictions == ALS_REFERENCE_TEST_PREDICTIONS
    assert report.test_rmse == pytest.approx(ALS_REFERENCE_TEST_RMSE, abs=1e-4)
    assert len(report.recommendations) == ALS_REFERENCE_RECOMMENDATIONS
