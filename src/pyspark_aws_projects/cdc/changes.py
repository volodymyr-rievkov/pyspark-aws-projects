from typing import TYPE_CHECKING

from pyspark_aws_projects.cdc.models import DELETE, INSERT, UPDATE, OpCounts

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql import Row


def to_op_counts(rows: "Sequence[Row]", source: str) -> OpCounts:
    """Turn (op, count) rows into OpCounts; an op outside I/U/D raises ValueError."""
    counts = {row[0]: row[1] for row in rows}
    unknown = counts.keys() - {INSERT, UPDATE, DELETE}
    if unknown:
        ops = ", ".join(sorted(str(op) for op in unknown))
        raise ValueError(f"unknown change operations in {source}: {ops}")  # noqa: TRY003
    return OpCounts(counts.get(INSERT, 0), counts.get(UPDATE, 0), counts.get(DELETE, 0))
