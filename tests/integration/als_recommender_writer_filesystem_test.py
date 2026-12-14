import csv
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.als_recommender.pipeline import save_recommendations
from pyspark_aws_projects.als_recommender.schema import RECOMMENDATION_COLUMNS

pytestmark = pytest.mark.usefixtures("local_writes")

ROWS = [
    (1, 5, 'Movie "Six", Part 2', 4.5),
    (1, 2, "Movie 2", 3.0),
    (2, 7, None, 2.5),
]


def _save(spark: SparkSession, output: Path) -> None:
    frame = spark.createDataFrame(ROWS, schema=list(RECOMMENDATION_COLUMNS)).coalesce(1)
    save_recommendations(frame, str(output))


def _read(output: Path) -> list[list[str]]:
    parts = list(output.glob("part-*.csv"))
    assert len(parts) == 1
    with parts[0].open(encoding="utf-8", newline="") as handle:
        return list(csv.reader(handle))


def test_one_part_file_with_header_and_the_original_titles_in_order(spark: SparkSession, tmp_path: Path) -> None:
    output = tmp_path / "recs"

    _save(spark, output)

    rows = _read(output)
    assert ",".join(rows[0]) == ",".join(RECOMMENDATION_COLUMNS)
    assert [row[2] for row in rows[1:]] == ['Movie "Six", Part 2', "Movie 2", ""]
    assert [row[:2] for row in rows[1:]] == [["1", "5"], ["1", "2"], ["2", "7"]]


def test_a_second_save_to_the_same_directory_overwrites(spark: SparkSession, tmp_path: Path) -> None:
    output = tmp_path / "recs"
    _save(spark, output)

    _save(spark, output)

    assert len(_read(output)) == len(ROWS) + 1
