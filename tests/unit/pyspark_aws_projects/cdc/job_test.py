from pathlib import Path
from types import SimpleNamespace

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.cdc.job import run_job
from pyspark_aws_projects.cdc.merge import CHANGE_SCHEMA, PERSON_SCHEMA
from pyspark_aws_projects.cdc.models import OpCounts, RunSummary
from tests.shared.constants import CDC_SAMPLE_RUN
from tests.shared.factories.cdc import CdcSettingsFactory, RunSummaryFactory

SETTINGS = CdcSettingsFactory.build()
LOAD_KEY = "ahmad_schema/Persons/LOAD00000001.csv"
CHANGES_KEY = "ahmad_schema/Persons/20260101-000000000.csv"
PREVIOUS = "snapshots/0001-LOAD00000001/"


def _run(job_mocks: SimpleNamespace, workdir: Path, key: str = CHANGES_KEY) -> RunSummary:
    return run_job(job_mocks.spark, job_mocks.s3, SETTINGS.final_bucket, SETTINGS.temp_bucket, key, workdir)


@pytest.fixture(autouse=True)
def _clients(job_mocks: SimpleNamespace, mocker: MockerFixture) -> None:
    job_mocks.spark = mocker.MagicMock(name="spark")
    job_mocks.s3 = mocker.MagicMock(name="s3")


def test_change_file_reproduces_the_sample_run(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    summary = _run(job_mocks, tmp_path)

    assert summary == CDC_SAMPLE_RUN


def test_change_file_reads_input_and_latest_snapshot_then_applies(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    _run(job_mocks, tmp_path)

    job_mocks.download_file.assert_called_once_with(
        job_mocks.s3, SETTINGS.temp_bucket, CHANGES_KEY, tmp_path / "input" / "20260101-000000000.csv"
    )
    job_mocks.read_source.assert_called_once_with(
        job_mocks.spark, str(tmp_path / "input" / "20260101-000000000.csv"), CHANGE_SCHEMA
    )
    job_mocks.download_snapshot.assert_called_once_with(
        job_mocks.s3, SETTINGS.final_bucket, PREVIOUS, tmp_path / "current"
    )
    job_mocks.read_snapshot.assert_called_once_with(job_mocks.spark, str(tmp_path / "current"))
    job_mocks.apply_changes.assert_called_once_with(
        job_mocks.read_snapshot.return_value, job_mocks.read_source.return_value
    )


def test_change_file_writes_then_uploads_to_the_next_snapshot(
    job_mocks: SimpleNamespace, tmp_path: Path, mocker: MockerFixture
) -> None:
    manager = mocker.Mock()
    manager.attach_mock(job_mocks.write_snapshot, "write")
    manager.attach_mock(job_mocks.ensure_bucket, "ensure")
    manager.attach_mock(job_mocks.upload_snapshot, "upload")

    _run(job_mocks, tmp_path)

    assert [call[0] for call in manager.mock_calls] == ["write", "ensure", "upload"]
    job_mocks.write_snapshot.assert_called_once_with(job_mocks.apply_changes.return_value, str(tmp_path / "output"))
    job_mocks.ensure_bucket.assert_called_once_with(job_mocks.s3, SETTINGS.final_bucket)
    job_mocks.upload_snapshot.assert_called_once_with(
        job_mocks.s3, tmp_path / "output", SETTINGS.final_bucket, "snapshots/0002-20260101-000000000/"
    )


@pytest.mark.parametrize(
    ("prefixes", "target"),
    [
        (["snapshots/0001-a/", "snapshots/0009-b/"], "snapshots/0010-20260101-000000000/"),
        (["snapshots/0003-a/"], "snapshots/0004-20260101-000000000/"),
    ],
)
def test_change_file_target_follows_the_newest_snapshot(
    job_mocks: SimpleNamespace, tmp_path: Path, prefixes: list[str], target: str
) -> None:
    job_mocks.list_snapshots.return_value = prefixes

    summary = _run(job_mocks, tmp_path)

    assert summary.snapshot == f"s3://{SETTINGS.final_bucket}/{target}"
    assert job_mocks.download_snapshot.call_args.args[2] == prefixes[-1]


def test_full_load_ignores_previous_snapshots(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    job_mocks.read_source.return_value.count.return_value = 4

    summary = _run(job_mocks, tmp_path, LOAD_KEY)

    assert summary == RunSummaryFactory.build(
        source=f"s3://{SETTINGS.temp_bucket}/{LOAD_KEY}",
        snapshot=f"s3://{SETTINGS.final_bucket}/snapshots/0002-LOAD00000001/",
        rows=4,
        changes=None,
        previous_rows=None,
    )
    job_mocks.read_source.assert_called_once_with(
        job_mocks.spark, str(tmp_path / "input" / "LOAD00000001.csv"), PERSON_SCHEMA
    )
    job_mocks.download_snapshot.assert_not_called()
    job_mocks.apply_changes.assert_not_called()
    job_mocks.write_snapshot.assert_called_once_with(job_mocks.read_source.return_value, str(tmp_path / "output"))


def test_full_load_without_snapshots_starts_at_one(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    job_mocks.list_snapshots.return_value = []
    job_mocks.read_source.return_value.count.return_value = 4

    summary = _run(job_mocks, tmp_path, LOAD_KEY)

    assert summary.snapshot.endswith("/snapshots/0001-LOAD00000001/")


def _assert_nothing_written(job_mocks: SimpleNamespace) -> None:
    job_mocks.write_snapshot.assert_not_called()
    job_mocks.ensure_bucket.assert_not_called()
    job_mocks.upload_snapshot.assert_not_called()


def test_change_file_without_a_snapshot_fails_before_any_write(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    job_mocks.list_snapshots.return_value = []

    with pytest.raises(
        ValueError, match=rf"^no snapshot in s3://{SETTINGS.final_bucket}/snapshots/ yet; process a LOAD file first$"
    ):
        _run(job_mocks, tmp_path)

    job_mocks.download_snapshot.assert_not_called()
    _assert_nothing_written(job_mocks)


@pytest.mark.parametrize("key", [LOAD_KEY, CHANGES_KEY])
def test_rows_without_an_id_fail_before_any_write(job_mocks: SimpleNamespace, tmp_path: Path, key: str) -> None:
    job_mocks.count_missing_ids.return_value = 2

    with pytest.raises(ValueError, match=rf"^2 rows without an id in s3://{SETTINGS.temp_bucket}/{key}$"):
        _run(job_mocks, tmp_path, key)

    job_mocks.apply_changes.assert_not_called()
    _assert_nothing_written(job_mocks)


def test_unknown_ops_fail_before_any_write(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    job_mocks.count_ops.return_value = [("I", 1), ("X", 1), (None, 2)]

    with pytest.raises(
        ValueError, match=rf"^unknown change operations in s3://{SETTINGS.temp_bucket}/{CHANGES_KEY}: None, X$"
    ):
        _run(job_mocks, tmp_path)

    job_mocks.apply_changes.assert_not_called()
    _assert_nothing_written(job_mocks)


def test_empty_change_file_keeps_the_previous_row_count(job_mocks: SimpleNamespace, tmp_path: Path) -> None:
    job_mocks.count_ops.return_value = []
    job_mocks.apply_changes.return_value.count.return_value = 4

    summary = _run(job_mocks, tmp_path)

    assert (summary.changes, summary.rows, summary.previous_rows) == (OpCounts(0, 0, 0), 4, 4)
