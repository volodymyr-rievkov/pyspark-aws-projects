import pytest
from pyspark.sql import Row

from pyspark_aws_projects.etl_postgres.models import WordSummary
from pyspark_aws_projects.etl_postgres.summary import DISTINCT, TOTAL, to_summary
from tests.shared.constants import ETL_SAMPLE_SUMMARY
from tests.shared.factories.words import WordCountFactory


def test_to_summary_builds_sorted_summary() -> None:
    rows = [WordCountFactory.build_row(word=item.word, count=item.count) for item in ETL_SAMPLE_SUMMARY.top]
    rows.reverse()
    totals = Row(**{TOTAL: ETL_SAMPLE_SUMMARY.total_words, DISTINCT: ETL_SAMPLE_SUMMARY.distinct_words})

    assert to_summary(ETL_SAMPLE_SUMMARY.lines_read, totals, rows) == ETL_SAMPLE_SUMMARY


@pytest.mark.parametrize("lines_read", [0, 2])
def test_to_summary_of_nothing_counts_none_total_as_zero(lines_read: int) -> None:
    totals = Row(**{TOTAL: None, DISTINCT: 0})

    assert to_summary(lines_read, totals, []) == WordSummary(lines_read, 0, 0, [])
