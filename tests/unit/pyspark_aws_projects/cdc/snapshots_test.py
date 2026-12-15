import pytest

from pyspark_aws_projects.cdc.snapshots import is_full_load, latest_snapshot, next_snapshot, s3_uri


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("LOAD00000001.csv", True),
        ("a/b/LOAD1.csv", True),
        ("20260101-000000000.csv", False),
        ("a/LOAD/x.csv", False),
    ],
)
def test_is_full_load_checks_only_the_file_name(key: str, expected: bool) -> None:
    assert is_full_load(key) is expected


def test_latest_snapshot_of_nothing_is_none() -> None:
    assert latest_snapshot([]) is None


def test_latest_snapshot_is_the_greatest_prefix() -> None:
    assert latest_snapshot(["snapshots/0002-b/", "snapshots/0010-c/", "snapshots/0001-a/"]) == "snapshots/0010-c/"


def test_next_snapshot_starts_at_one() -> None:
    assert next_snapshot([], "p/LOAD00000001.csv") == "snapshots/0001-LOAD00000001/"


@pytest.mark.parametrize(
    ("prefixes", "expected"),
    [
        (["snapshots/0001-LOAD00000001/"], "snapshots/0002-20260101-000000000/"),
        (["snapshots/0002-x/", "snapshots/0009-x/"], "snapshots/0010-20260101-000000000/"),
    ],
)
def test_next_snapshot_follows_the_newest(prefixes: list[str], expected: str) -> None:
    assert next_snapshot(prefixes, "p/20260101-000000000.csv") == expected


def test_s3_uri() -> None:
    assert s3_uri("bucket", "a/b.csv") == "s3://bucket/a/b.csv"
