import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from pyspark_aws_projects.streaming import __main__ as cli
from pyspark_aws_projects.streaming.report import format_report
from pyspark_aws_projects.streaming.stream import SPARK_CONFIG
from tests.shared.constants import STREAMING_SAMPLE_REPORT


def test_main_once_prints_report_and_stops_spark(
    spark_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = cli.main([str(tmp_path)])

    spark = spark_mocks.create.return_value
    counts = spark_mocks.count_words.return_value
    assert code == 0
    assert capsys.readouterr().out == format_report(STREAMING_SAMPLE_REPORT)
    spark_mocks.create.assert_called_once_with(cli.APP_NAME, config=SPARK_CONFIG)
    spark_mocks.read.assert_called_once_with(spark, str(tmp_path))
    spark_mocks.count_words.assert_called_once_with(spark_mocks.read.return_value)
    spark_mocks.count_once.assert_called_once_with(spark, counts, None)
    spark_mocks.watch.assert_not_called()
    spark.stop.assert_called_once_with()


def test_main_checkpoint_reaches_count_once(spark_mocks: SimpleNamespace, tmp_path: Path) -> None:
    cli.main([str(tmp_path), "--checkpoint", "ckpt"])

    spark_mocks.count_once.assert_called_once_with(
        spark_mocks.create.return_value, spark_mocks.count_words.return_value, "ckpt"
    )


def test_main_watch_prints_banner_and_calls_watch(
    spark_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = cli.main([str(tmp_path), "--watch"])

    assert code == 0
    assert capsys.readouterr().out == f"Watching {tmp_path}, stop with Ctrl+C\n"
    spark_mocks.watch.assert_called_once_with(spark_mocks.count_words.return_value, None, None)
    spark_mocks.count_once.assert_not_called()
    spark_mocks.create.return_value.stop.assert_called_once_with()


def test_main_watch_passes_timeout_and_checkpoint(spark_mocks: SimpleNamespace, tmp_path: Path) -> None:
    cli.main([str(tmp_path), "--watch", "--timeout", "7", "--checkpoint", "ckpt"])

    spark_mocks.watch.assert_called_once_with(spark_mocks.count_words.return_value, "ckpt", 7)


@pytest.mark.parametrize("failing", ["count_once", "watch"])
def test_main_stops_spark_and_propagates_when_the_query_fails(
    spark_mocks: SimpleNamespace, tmp_path: Path, failing: str
) -> None:
    getattr(spark_mocks, failing).side_effect = RuntimeError("boom")
    argv = [str(tmp_path)] if failing == "count_once" else [str(tmp_path), "--watch"]

    with pytest.raises(RuntimeError, match="boom"):
        cli.main(argv)

    spark_mocks.create.return_value.stop.assert_called_once_with()


def test_main_reports_missing_folder_without_starting_spark(
    spark_mocks: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "missing"

    code = cli.main([str(missing)])

    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == f"error: input folder not found: {missing}\n"
    assert captured.out == ""
    spark_mocks.create.assert_not_called()


def test_main_reports_a_file_path_as_missing_folder(spark_mocks: SimpleNamespace, tmp_path: Path) -> None:
    a_file = tmp_path / "a.txt"
    a_file.write_text("x", encoding="utf-8")

    assert cli.main([str(a_file)]) == 1
    spark_mocks.create.assert_not_called()


@pytest.mark.parametrize("extra", [["--timeout", "5"], ["--watch", "--timeout", "0"], ["--watch", "--timeout", "x"]])
def test_main_bad_option_is_a_usage_error(spark_mocks: SimpleNamespace, tmp_path: Path, extra: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([str(tmp_path), *extra])

    assert exit_info.value.code == 2
    spark_mocks.create.assert_not_called()


def test_main_without_arguments_is_a_usage_error(spark_mocks: SimpleNamespace) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([])

    assert exit_info.value.code == 2
    spark_mocks.create.assert_not_called()


def test_main_reads_arguments_from_sys_argv_by_default(
    spark_mocks: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["prog", str(tmp_path)])

    assert cli.main() == 0
    assert capsys.readouterr().out == format_report(STREAMING_SAMPLE_REPORT)
    spark_mocks.count_once.assert_called_once()
