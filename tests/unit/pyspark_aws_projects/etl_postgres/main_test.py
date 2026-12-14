import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.etl_postgres import __main__ as cli
from pyspark_aws_projects.etl_postgres.pipeline import DEFAULT_TOP, SPARK_CONFIG
from pyspark_aws_projects.etl_postgres.report import format_report
from pyspark_aws_projects.etl_postgres.settings import DEFAULT_TABLE, PASSWORD_ENV, TABLE_ENV
from tests.shared.constants import ETL_SAMPLE_SUMMARY, ETL_SAMPLE_TEXT
from tests.shared.factories.etl_postgres import PostgresSettingsFactory

ENVIRON = {PASSWORD_ENV: "pw"}
NO_PASSWORD_MESSAGE = f"error: {PASSWORD_ENV} is not set\n"


@pytest.fixture
def input_file(tmp_path: Path) -> Path:
    path = tmp_path / "input.txt"
    path.write_bytes(ETL_SAMPLE_TEXT)
    return path


def test_main_saves_prints_the_report_and_stops_spark(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = cli.main([str(input_file)], ENVIRON)

    spark = cli_mocks.create.return_value
    lines = cli_mocks.read.return_value
    counts = cli_mocks.count_words.return_value
    settings = PostgresSettingsFactory.build(password=ENVIRON[PASSWORD_ENV])
    assert code == 0
    assert capsys.readouterr().out == format_report(ETL_SAMPLE_SUMMARY, DEFAULT_TABLE, "overwrite")
    cli_mocks.create.assert_called_once_with(cli.APP_NAME, config=SPARK_CONFIG)
    cli_mocks.read.assert_called_once_with(spark, str(input_file))
    cli_mocks.count_words.assert_called_once_with(lines)
    cli_mocks.save.assert_called_once_with(counts, settings, "overwrite")
    cli_mocks.summarize.assert_called_once_with(lines, counts, DEFAULT_TOP)
    spark.stop.assert_called_once_with()


def test_main_saves_before_it_summarizes(cli_mocks: SimpleNamespace, input_file: Path, mocker: MockerFixture) -> None:
    manager = mocker.Mock()
    manager.attach_mock(cli_mocks.save, "save")
    manager.attach_mock(cli_mocks.summarize, "summarize")

    cli.main([str(input_file)], ENVIRON)

    assert [call[0] for call in manager.mock_calls] == ["save", "summarize"]


def test_main_mode_and_top_reach_the_steps_and_the_report(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cli.main([str(input_file), "--mode", "append", "--top", "3"], ENVIRON)

    assert cli_mocks.save.call_args.args[2] == "append"
    assert cli_mocks.summarize.call_args.args[2] == 3
    assert capsys.readouterr().out == format_report(ETL_SAMPLE_SUMMARY, DEFAULT_TABLE, "append")


def test_main_table_from_the_environment_reaches_save_and_report(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cli.main([str(input_file)], {**ENVIRON, TABLE_ENV: "etl.other"})

    assert cli_mocks.save.call_args.args[1].table == "etl.other"
    assert capsys.readouterr().out == format_report(ETL_SAMPLE_SUMMARY, "etl.other", "overwrite")


def test_main_stops_spark_and_prints_nothing_when_save_fails(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_mocks.save.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        cli.main([str(input_file)], ENVIRON)

    assert capsys.readouterr().out == ""
    cli_mocks.summarize.assert_not_called()
    cli_mocks.create.return_value.stop.assert_called_once_with()


def test_main_stops_spark_and_propagates_when_summarize_fails(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cli_mocks.summarize.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        cli.main([str(input_file)], ENVIRON)

    assert capsys.readouterr().out == ""
    cli_mocks.create.return_value.stop.assert_called_once_with()


@pytest.mark.parametrize("kind", ["missing", "folder"])
def test_main_reports_a_bad_input_path_without_starting_spark(
    cli_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    path = tmp_path / "missing" if kind == "missing" else tmp_path

    code = cli.main([str(path)], ENVIRON)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == f"error: input file not found: {path}\n"
    assert captured.out == ""
    cli_mocks.create.assert_not_called()


@pytest.mark.parametrize("environ", [{}, {PASSWORD_ENV: ""}])
def test_main_reports_a_missing_password_without_starting_spark(
    cli_mocks: SimpleNamespace, input_file: Path, capsys: pytest.CaptureFixture[str], environ: dict[str, str]
) -> None:
    code = cli.main([str(input_file)], environ)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == NO_PASSWORD_MESSAGE
    assert captured.out == ""
    cli_mocks.create.assert_not_called()


@pytest.mark.parametrize("extra", [["--mode", "x"], ["--top", "0"], ["--top", "x"]])
def test_main_bad_option_is_a_usage_error(cli_mocks: SimpleNamespace, input_file: Path, extra: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([str(input_file), *extra], ENVIRON)

    assert exit_info.value.code == 2
    cli_mocks.create.assert_not_called()


def test_main_without_arguments_is_a_usage_error(cli_mocks: SimpleNamespace) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([], ENVIRON)

    assert exit_info.value.code == 2
    cli_mocks.create.assert_not_called()


def test_main_reads_the_environment_by_default(
    cli_mocks: SimpleNamespace, input_file: Path, mocker: MockerFixture
) -> None:
    mocker.patch.dict("os.environ", ENVIRON)

    assert cli.main([str(input_file)]) == 0
    assert cli_mocks.save.call_args.args[1].password == ENVIRON[PASSWORD_ENV]


def test_main_reads_arguments_from_sys_argv_by_default(
    cli_mocks: SimpleNamespace, input_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sys, "argv", ["prog", str(input_file)])

    assert cli.main(environ=ENVIRON) == 0
    cli_mocks.summarize.assert_called_once()
