from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql
from pyspark.sql import SparkSession

from pyspark_aws_projects.common.words import count_words
from pyspark_aws_projects.etl_postgres.pipeline import DEFAULT_TOP, read_lines, save_counts, summarize
from pyspark_aws_projects.etl_postgres.settings import PostgresSettings
from tests.shared.constants import ETL_REFERENCE_SUMMARY

REFERENCE_FILE = Path(__file__).resolve().parents[2] / "data" / "etl_postgres" / "WordData.txt"

pytestmark = pytest.mark.skipif(not REFERENCE_FILE.is_file(), reason="data/etl_postgres/WordData.txt not found")


def test_pipeline_matches_the_course_reference_answers(
    spark: SparkSession, postgres: psycopg.Connection[tuple[Any, ...]], pg_settings: PostgresSettings
) -> None:
    lines = read_lines(spark, str(REFERENCE_FILE))
    counts = count_words(lines)

    save_counts(counts, pg_settings, "overwrite")

    query = sql.SQL('SELECT count(*), sum("count") FROM {}').format(sql.Identifier(*pg_settings.table.split(".")))
    assert summarize(lines, counts, DEFAULT_TOP) == ETL_REFERENCE_SUMMARY
    assert postgres.execute(query).fetchone() == (
        ETL_REFERENCE_SUMMARY.distinct_words,
        ETL_REFERENCE_SUMMARY.total_words,
    )
