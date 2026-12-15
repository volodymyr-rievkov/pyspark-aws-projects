import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, call

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.cdc import __main__ as cli
from pyspark_aws_projects.cdc.report import format_run
from pyspark_aws_projects.cdc.settings import FINAL_BUCKET_ENV, TEMP_BUCKET_ENV
from tests.shared.constants import CDC_SAMPLE_CHANGES_CSV, CDC_SAMPLE_DUMP, CDC_SAMPLE_LOAD_CSV, CDC_SAMPLE_RUN
from tests.shared.factories.cdc import CdcSettingsFactory

SETTINGS = CdcSettingsFactory.build()
LOAD_KEY = "ahmad_schema/Persons/LOAD00000001.csv"
CHANGES_KEY = "ahmad_schema/Persons/20260101-000000000.csv"
JOB_ARGS = ["job", "--s3_target_path_bucket", SETTINGS.temp_bucket, "--s3_target_path_key", CHANGES_KEY]


@pytest.fixture
def dump_file(tmp_path: Path) -> Path:
    path = tmp_path / "Dump"
    path.write_text(CDC_SAMPLE_DUMP, encoding="utf-8")
    return path


def test_dms_uploads_both_files_and_prints_two_lines(
    cli_mocks: SimpleNamespace, dump_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = cli.main(["dms", str(dump_file)], {})

    assert code == 0
    cli_mocks.ensure_bucket.assert_called_once_with(cli_mocks.s3, SETTINGS.temp_bucket)
    assert cli_mocks.upload_text.call_args_list == [
        call(cli_mocks.s3, SETTINGS.temp_bucket, LOAD_KEY, CDC_SAMPLE_LOAD_CSV),
        call(cli_mocks.s3, SETTINGS.temp_bucket, CHANGES_KEY, CDC_SAMPLE_CHANGES_CSV),
    ]
    assert capsys.readouterr().out == (
        f"Uploaded 4 rows to s3://{SETTINGS.temp_bucket}/{LOAD_KEY}\n"
        f"Uploaded 6 changes to s3://{SETTINGS.temp_bucket}/{CHANGES_KEY}\n"
    )


def test_dms_creates_the_bucket_before_the_uploads(
    cli_mocks: SimpleNamespace, dump_file: Path, mocker: MockerFixture
) -> None:
    manager = mocker.Mock()
    manager.attach_mock(cli_mocks.ensure_bucket, "ensure")
    manager.attach_mock(cli_mocks.upload_text, "upload")

    cli.main(["dms", str(dump_file)], {})

    assert [entry[0] for entry in manager.mock_calls] == ["ensure", "upload", "upload"]


@pytest.mark.parametrize("make_path", [lambda tmp: tmp / "missing", lambda tmp: tmp])
def test_dms_missing_file_or_folder_fails_without_aws(
    cli_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str], make_path: object
) -> None:
    path = make_path(tmp_path)  # type: ignore[operator]

    code = cli.main(["dms", str(path)], {})

    captured = capsys.readouterr()
    assert (code, captured.out, captured.err) == (1, "", f"error: input file not found: {path}\n")
    assert cli_mocks.s3.mock_calls == []
    cli_mocks.ensure_bucket.assert_not_called()
    cli_mocks.upload_text.assert_not_called()


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("INSERT INTO s.t VALUES (1,'a','b');\n", "error: change marker not found: Commands for CDC\n"),
        (
            "INSERT INTO s.t VALUES (1,'a','b');\nINSERT INTO s.t VALUES (1,'a','b');\n// Commands for CDC\n",
            "error: line 2: duplicate id 1\n",
        ),
    ],
)
def test_dms_bad_dump_fails_and_uploads_nothing(
    cli_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str], text: str, message: str
) -> None:
    path = tmp_path / "Dump"
    path.write_text(text, encoding="utf-8")

    code = cli.main(["dms", str(path)], {})

    captured = capsys.readouterr()
    assert (code, captured.out, captured.err) == (1, "", message)
    cli_mocks.ensure_bucket.assert_not_called()
    cli_mocks.upload_text.assert_not_called()


def test_job_prints_the_report_and_stops_spark(cli_mocks: SimpleNamespace, capsys: pytest.CaptureFixture[str]) -> None:
    code = cli.main(JOB_ARGS, {})

    spark = cli_mocks.create.return_value
    assert code == 0
    assert capsys.readouterr().out == format_run(CDC_SAMPLE_RUN)
    cli_mocks.object_exists.assert_called_once_with(cli_mocks.s3, SETTINGS.temp_bucket, CHANGES_KEY)
    cli_mocks.create.assert_called_once_with(cli.APP_NAME)
    cli_mocks.run_job.assert_called_once_with(
        spark, cli_mocks.s3, SETTINGS.final_bucket, SETTINGS.temp_bucket, CHANGES_KEY, ANY
    )
    assert isinstance(cli_mocks.run_job.call_args.args[5], Path)
    spark.stop.assert_called_once_with()


def test_job_missing_object_fails_without_starting_spark(
    cli_mocks: SimpleNamespace, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_mocks.object_exists.return_value = False

    code = cli.main(JOB_ARGS, {})

    captured = capsys.readouterr()
    assert (code, captured.out) == (1, "")
    assert captured.err == f"error: input not found: s3://{SETTINGS.temp_bucket}/{CHANGES_KEY}\n"
    cli_mocks.create.assert_not_called()
    cli_mocks.run_job.assert_not_called()


def test_job_value_error_is_reported_and_spark_stopped(
    cli_mocks: SimpleNamespace, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_mocks.run_job.side_effect = ValueError("boom")

    code = cli.main(JOB_ARGS, {})

    captured = capsys.readouterr()
    assert (code, captured.out, captured.err) == (1, "", "error: boom\n")
    cli_mocks.create.return_value.stop.assert_called_once_with()


def test_job_other_errors_propagate_after_stopping_spark(cli_mocks: SimpleNamespace) -> None:
    cli_mocks.run_job.side_effect = RuntimeError("spark broke")

    with pytest.raises(RuntimeError, match="spark broke"):
        cli.main(JOB_ARGS, {})

    cli_mocks.create.return_value.stop.assert_called_once_with()


def test_job_uses_the_buckets_of_the_environment(cli_mocks: SimpleNamespace) -> None:
    cli.main(JOB_ARGS, {FINAL_BUCKET_ENV: "my-final"})

    assert cli_mocks.run_job.call_args.args[2] == "my-final"


def test_default_environ_is_os_environ(cli_mocks: SimpleNamespace, dump_file: Path, mocker: MockerFixture) -> None:
    mocker.patch.dict(os.environ, {TEMP_BUCKET_ENV: "from-os-environ"})

    cli.main(["dms", str(dump_file)])

    cli_mocks.ensure_bucket.assert_called_once_with(cli_mocks.s3, "from-os-environ")


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["dms"],
        ["job"],
        ["job", "--s3_target_path_bucket", "b"],
        ["job", "--s3_target_path_key", "k"],
        ["other"],
    ],
)
def test_bad_command_line_is_a_usage_error(cli_mocks: SimpleNamespace, argv: list[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(argv, {})

    assert excinfo.value.code == 2
    cli_mocks.object_exists.assert_not_called()
