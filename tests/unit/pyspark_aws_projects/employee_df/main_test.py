import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.employee_df import __main__ as cli
from pyspark_aws_projects.employee_df.report import format_report
from pyspark_aws_projects.employee_df.rules import SENIOR_AGE
from pyspark_aws_projects.employee_df.schema import HEADER
from tests.shared.constants import EMPLOYEE_SAMPLE_REPORT


@pytest.fixture
def csv_path(tmp_path: Path) -> Path:
    path = tmp_path / "employees.csv"
    path.write_text(HEADER + "\n", encoding="utf-8")
    return path


@pytest.fixture
def spark_mocks(mocker: MockerFixture) -> SimpleNamespace:
    return SimpleNamespace(
        create=mocker.patch.object(cli, "create_spark_session"),
        load=mocker.patch.object(cli, "load_employees"),
        build=mocker.patch.object(cli, "build_report", return_value=EMPLOYEE_SAMPLE_REPORT),
        save=mocker.patch.object(cli, "save_seniors"),
    )


def test_main_prints_report_and_stops_spark(
    spark_mocks: SimpleNamespace, csv_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    create, load, build = spark_mocks.create, spark_mocks.load, spark_mocks.build

    code = cli.main([str(csv_path)])

    assert code == 0
    assert capsys.readouterr().out == format_report(EMPLOYEE_SAMPLE_REPORT)
    create.assert_called_once_with(cli.APP_NAME)
    load.assert_called_once_with(create.return_value, str(csv_path))
    build.assert_called_once_with(load.return_value)
    create.return_value.stop.assert_called_once_with()
    spark_mocks.save.assert_not_called()


def test_main_with_output_saves_and_prints_saved_line_after_report(
    spark_mocks: SimpleNamespace, csv_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = cli.main([str(csv_path), "--output", "out/seniors"])

    assert code == 0
    saved_line = f"Saved employees older than {SENIOR_AGE} to out/seniors\n"
    assert capsys.readouterr().out == format_report(EMPLOYEE_SAMPLE_REPORT) + saved_line
    spark_mocks.save.assert_called_once_with(spark_mocks.load.return_value, "out/seniors")
    spark_mocks.create.return_value.stop.assert_called_once_with()


def test_main_reads_arguments_from_sys_argv_by_default(
    spark_mocks: SimpleNamespace,
    csv_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "argv", ["prog", str(csv_path)])

    assert cli.main() == 0
    assert "Employees: 8" in capsys.readouterr().out
    spark_mocks.build.assert_called_once()


def test_main_stops_spark_and_propagates_when_analysis_fails(spark_mocks: SimpleNamespace, csv_path: Path) -> None:
    spark_mocks.build.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        cli.main([str(csv_path)])

    spark_mocks.create.return_value.stop.assert_called_once_with()


def test_main_reports_missing_file_without_starting_spark(
    spark_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "missing.csv"

    code = cli.main([str(missing)])

    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == f"error: input file not found: {missing}\n"
    assert captured.out == ""
    spark_mocks.create.assert_not_called()


def test_main_without_arguments_is_a_usage_error(spark_mocks: SimpleNamespace) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([])

    assert exit_info.value.code == 2
    spark_mocks.create.assert_not_called()
