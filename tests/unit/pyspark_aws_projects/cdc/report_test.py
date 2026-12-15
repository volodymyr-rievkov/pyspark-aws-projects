from pyspark_aws_projects.cdc.models import OpCounts
from pyspark_aws_projects.cdc.report import format_run, format_upload
from tests.shared.constants import CDC_SAMPLE_RUN
from tests.shared.factories.cdc import RunSummaryFactory


def test_format_full_load() -> None:
    summary = RunSummaryFactory.build(
        source="s3://cdc-temp/ahmad_schema/Persons/LOAD00000001.csv",
        snapshot="s3://cdc-final/snapshots/0001-LOAD00000001/",
        rows=101,
        changes=None,
        previous_rows=None,
    )

    assert format_run(summary) == (
        "Input: s3://cdc-temp/ahmad_schema/Persons/LOAD00000001.csv (full load)\n"
        "Rows: 101\n"
        "Snapshot: s3://cdc-final/snapshots/0001-LOAD00000001/\n"
    )


def test_format_changes_run() -> None:
    assert format_run(CDC_SAMPLE_RUN) == (
        "Input: s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv (changes: I=3 U=2 D=1)\n"
        "Rows: 4 -> 6\n"
        "Snapshot: s3://cdc-final/snapshots/0002-20260101-000000000/\n"
    )


def test_format_changes_run_with_other_counts() -> None:
    summary = RunSummaryFactory.build(changes=OpCounts(0, 0, 0), rows=4)

    assert "(changes: I=0 U=0 D=0)\nRows: 4 -> 4\n" in format_run(summary)


def test_format_upload() -> None:
    assert format_upload(101, "rows", "s3://b/k.csv") == "Uploaded 101 rows to s3://b/k.csv\n"
