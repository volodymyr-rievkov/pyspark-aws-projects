from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.report import NO_NEW_LINES, format_report
from tests.shared.constants import STREAMING_SAMPLE_REPORT

EXPECTED_SAMPLE = """\
Lines read in this run: 4
Words: 7 (4 distinct)

Word   Count
Mic        3
Apple      2
Bag        1
mic        1
"""


def test_format_report_matches_sample() -> None:
    assert format_report(STREAMING_SAMPLE_REPORT) == EXPECTED_SAMPLE


def test_format_report_no_lines_read() -> None:
    assert format_report(WordCountReport(lines_read=0, counts=[])) == f"Lines read in this run: 0\n{NO_NEW_LINES}\n"


def test_format_report_lines_without_words() -> None:
    text = format_report(WordCountReport(lines_read=2, counts=[]))

    assert text == "Lines read in this run: 2\nWords: 0 (0 distinct)\n\n(none)\n"


def test_format_report_has_no_trailing_whitespace_and_one_final_newline() -> None:
    text = format_report(STREAMING_SAMPLE_REPORT)

    assert text.endswith("\n")
    assert not text.endswith("\n\n")
    assert all(line == line.rstrip() for line in text.splitlines())
