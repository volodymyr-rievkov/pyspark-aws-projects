from typing import TYPE_CHECKING

from pyspark_aws_projects.common.words import to_word_counts
from pyspark_aws_projects.etl_postgres.models import WordSummary

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import Row

TOTAL = "total"  # alias of sum(count) in the aggregate
DISTINCT = "distinct"  # alias of count(*) in the aggregate


def to_summary(lines_read: int, totals: "Row", top_rows: "Sequence[Row]") -> WordSummary:
    """Build the summary from the aggregate row and the top rows; an empty sum counts as 0."""
    return WordSummary(lines_read, totals[TOTAL] or 0, totals[DISTINCT], to_word_counts(top_rows))
