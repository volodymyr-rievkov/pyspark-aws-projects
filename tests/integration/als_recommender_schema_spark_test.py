from collections.abc import Callable, Sequence
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from pyspark_aws_projects.als_recommender.schema import RATINGS_SCHEMA
from tests.shared.factories.als import RatingFactory


def _read_ratings(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.schema(RATINGS_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(str(path))


def test_schema_reads_factory_lines_into_rating_values(
    spark: SparkSession, als_csvs: Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]
) -> None:
    ratings = [RatingFactory.build(user_id=1), RatingFactory.build(user_id=2, rating=None)]
    path, _ = als_csvs([RatingFactory.build_line(**asdict(rating)) for rating in ratings], [])

    frame = _read_ratings(spark, path)

    assert [row.asDict() for row in frame.collect()] == [
        {"userId": 1, "movieId": 1, "rating": 4.0, "timestamp": 964982703},
        {"userId": 2, "movieId": 1, "rating": None, "timestamp": 964982703},
    ]


def test_schema_raises_malformed_record_on_a_bad_number(
    spark: SparkSession, als_csvs: Callable[[Sequence[str], Sequence[str]], tuple[Path, Path]]
) -> None:
    path, _ = als_csvs([RatingFactory.build_line(), "1,1,abc,964982703"], [])

    frame = _read_ratings(spark, path)

    with pytest.raises(Exception, match="MALFORMED_RECORD_IN_PARSING"):
        frame.collect()
