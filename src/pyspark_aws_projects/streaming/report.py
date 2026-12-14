from pyspark_aws_projects.common.table import format_table
from pyspark_aws_projects.streaming.models import WordCountReport

NO_NEW_LINES = "No new lines: nothing to count."


def _body(report: WordCountReport) -> list[str]:
    total = sum(item.count for item in report.counts)
    rows = [(item.word, str(item.count)) for item in report.counts]
    return [
        f"Words: {total} ({len(report.counts)} distinct)",
        "",
        *format_table(("Word", "Count"), rows, left_aligned=1),
    ]


def format_report(report: WordCountReport) -> str:
    """Render the run summary, or a notice when no lines were read."""
    lines = [f"Lines read in this run: {report.lines_read}"]
    lines += [NO_NEW_LINES] if report.lines_read == 0 else _body(report)
    return "\n".join(lines) + "\n"
