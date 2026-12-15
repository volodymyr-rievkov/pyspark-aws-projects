import pytest
from pyspark.sql import Row

from pyspark_aws_projects.cdc.changes import to_op_counts
from pyspark_aws_projects.cdc.models import DELETE, INSERT, UPDATE, OpCounts

SOURCE = "s3://b/k.csv"


def test_all_three_ops() -> None:
    rows = [Row(op=UPDATE, count=2), Row(op=INSERT, count=3), Row(op=DELETE, count=1)]

    assert to_op_counts(rows, SOURCE) == OpCounts(inserts=3, updates=2, deletes=1)


def test_missing_ops_count_zero() -> None:
    assert to_op_counts([Row(op=DELETE, count=4)], SOURCE) == OpCounts(inserts=0, updates=0, deletes=4)


def test_no_rows_count_zero() -> None:
    assert to_op_counts([], SOURCE) == OpCounts(0, 0, 0)


@pytest.mark.parametrize(
    ("ops", "listed"),
    [(["X"], "X"), ([None], "None"), (["Z", "X", None], "None, X, Z")],
)
def test_unknown_ops_raise_with_the_sorted_ops(ops: list[str | None], listed: str) -> None:
    rows = [Row(op=INSERT, count=1), *(Row(op=op, count=1) for op in ops)]

    with pytest.raises(ValueError, match=f"unknown change operations in {SOURCE}: {listed}$"):
        to_op_counts(rows, SOURCE)
