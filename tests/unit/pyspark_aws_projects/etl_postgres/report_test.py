from pyspark_aws_projects.etl_postgres.report import format_report
from tests.shared.constants import ETL_SAMPLE_SUMMARY
from tests.shared.factories.etl_postgres import WordSummaryFactory

TABLE = "etl.word_counts"
EXPECTED_SAMPLE = """\
Lines read: 4
Words: 6 (4 distinct)
Wrote 4 rows to etl.word_counts (mode: overwrite)

Top words:
Word  Count
cat       2
the       2
The       1
"""
EXPECTED_EMPTY = """\
Lines read: 0
Words: 0 (0 distinct)
Wrote 0 rows to etl.word_counts (mode: append)

Top words:
(none)
"""


def test_format_report_matches_sample() -> None:
    assert format_report(ETL_SAMPLE_SUMMARY, TABLE, "overwrite") == EXPECTED_SAMPLE


def test_format_report_empty_summary() -> None:
    summary = WordSummaryFactory.build(lines_read=0, total_words=0, distinct_words=0, top=[])

    assert format_report(summary, TABLE, "append") == EXPECTED_EMPTY


def test_format_report_has_no_trailing_whitespace_and_one_final_newline() -> None:
    text = format_report(ETL_SAMPLE_SUMMARY, TABLE, "overwrite")

    assert text.endswith("\n")
    assert not text.endswith("\n\n")
    assert all(line == line.rstrip() for line in text.splitlines())
