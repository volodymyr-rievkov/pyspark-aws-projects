from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import Row, SparkSession

from pyspark_aws_projects.als_recommender.models import RecommenderReport
from pyspark_aws_projects.als_recommender.pipeline import (
    build_als,
    load_movies,
    load_ratings,
    run_pipeline,
    score,
    top_recommendations,
    with_titles,
)
from pyspark_aws_projects.als_recommender.schema import MOVIE_ID, RATING, RATINGS_SCHEMA, USER_ID
from pyspark_aws_projects.als_recommender.tuning import NO_RATINGS, TOP_K, best_result
from tests.shared.constants import ALS_SAMPLE_MOVIES, ALS_SAMPLE_RATINGS, TEST_TUNING
from tests.shared.factories.als import MovieFactory, RatingFactory

SEED = 42
CsvWriter = Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]


@pytest.fixture(scope="module")
def sample_run(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> RecommenderReport:
    """One full run on the sample; every ALS fit costs seconds."""
    folder = tmp_path_factory.mktemp("als_sample")
    ratings, movies = folder / "ratings.csv", folder / "movies.csv"
    ratings.write_text(
        "userId,movieId,rating,timestamp\n"
        + "".join(RatingFactory.build_line(**asdict(r)) + "\n" for r in ALS_SAMPLE_RATINGS),
        encoding="utf-8",
    )
    movies.write_text(
        "movieId,title,genres\n" + "".join(MovieFactory.build_line(**asdict(m)) + "\n" for m in ALS_SAMPLE_MOVIES),
        encoding="utf-8",
    )
    report, _ = run_pipeline(load_ratings(spark, str(ratings)), load_movies(spark, str(movies)), TEST_TUNING, SEED)
    return report


def test_full_run_counts_match_the_sample(sample_run: RecommenderReport) -> None:
    report = sample_run

    assert (report.ratings, report.users, report.movies) == (38, 6, 7)
    assert (report.train_ratings, report.test_ratings, report.test_predictions) == (30, 8, 6)
    assert report.seed == SEED
    assert report.folds == TEST_TUNING.folds


def test_full_run_grid_and_best_are_consistent(sample_run: RecommenderReport) -> None:
    report = sample_run

    assert [(g.rank, g.reg_param) for g in report.grid] == [(2, 0.1), (3, 0.1)]
    assert all(0 < g.rmse < float("inf") for g in report.grid)
    assert report.best == best_result(report.grid)
    assert report.test_rmse is not None
    assert 0 < report.test_rmse < float("inf")


def test_full_run_recommendations_are_sorted_five_per_user(sample_run: RecommenderReport) -> None:
    recs = sample_run.recommendations

    assert len(recs) == 30
    assert [r.user_id for r in recs] == [user for user in range(1, 7) for _ in range(TOP_K)]
    assert recs == sorted(recs, key=lambda r: (r.user_id, -r.predicted_rating, r.movie_id))


def test_with_titles_keeps_a_missing_title_and_breaks_rating_ties_by_movie(spark: SparkSession) -> None:
    recommendations = spark.createDataFrame(
        [
            Row(userId=1, movieId=7, rating=3.0),
            Row(userId=1, movieId=2, rating=3.0),
            Row(userId=1, movieId=1, rating=4.0),
        ]
    )
    movies = spark.createDataFrame(
        [Row(movieId=1, title="Movie 1", genres="x"), Row(movieId=2, title="Movie 2", genres="x")]
    )

    rows = with_titles(recommendations, movies).collect()

    assert [(r[USER_ID], r[MOVIE_ID], r["title"], r[RATING]) for r in rows] == [
        (1, 1, "Movie 1", 4.0),
        (1, 2, "Movie 2", 3.0),
        (1, 7, None, 3.0),
    ]


def _tiny_model(spark: SparkSession, movie_ids: Sequence[int]) -> object:
    rows = [(user, movie, float((user + movie) % 5 + 1)) for user in (1, 2) for movie in movie_ids]
    frame = spark.createDataFrame(rows, schema=[USER_ID, MOVIE_ID, RATING])
    return build_als(SEED, 1).setRank(2).setMaxIter(2).fit(frame)


def test_score_with_only_an_unseen_user_returns_no_predictions(spark: SparkSession) -> None:
    model = _tiny_model(spark, [1, 2, 3, 4])
    unseen_rating = RatingFactory.build(user_id=99)
    unseen = spark.createDataFrame([tuple(asdict(unseen_rating).values())], schema=RATINGS_SCHEMA)

    assert score(model, unseen) == (0, None)  # type: ignore[arg-type]


def test_few_movies_give_every_user_every_movie(spark: SparkSession) -> None:
    model = _tiny_model(spark, [1, 2, 3, 4])

    rows = top_recommendations(model, 5).collect()  # type: ignore[arg-type]

    assert len(rows) == 8


def test_empty_ratings_raise_before_any_fit(spark: SparkSession, als_csvs: CsvWriter) -> None:
    ratings, movies = als_csvs([], [])

    with pytest.raises(ValueError, match=NO_RATINGS):
        run_pipeline(load_ratings(spark, str(ratings)), load_movies(spark, str(movies)), TEST_TUNING, SEED)
