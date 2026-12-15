from pyspark_aws_projects.common.table import format_table
from pyspark_aws_projects.etl_postgres.models import WordSummary


def format_report(summary: WordSummary, table: str, mode: str) -> str:
    """Render the run summary with the top words as a table."""
    rows = [(item.word, str(item.count)) for item in summary.top]
    lines = [
        f"Lines read: {summary.lines_read}",
        f"Words: {summary.total_words} ({summary.distinct_words} distinct)",
        f"Wrote {summary.distinct_words} rows to {table} (mode: {mode})",
        "",
        "Top words:",
        *format_table(("Word", "Count"), rows, left_aligned=1),
    ]
    return "\n".join(lines) + "\n"
