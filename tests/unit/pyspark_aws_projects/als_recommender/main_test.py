import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.als_recommender import __main__ as cli
from pyspark_aws_projects.als_recommender.report import format_report
from pyspark_aws_projects.als_recommender.tuning import (
    COURSE_GRID,
    DEFAULT_BLOCKS,
    DEFAULT_SEED,
    SMALL_GRID,
)
from tests.shared.constants import ALS_SAMPLE_REPORT


@pytest.fixture
def csv_paths(tmp_path: Path) -> tuple[Path, Path]:
    ratings = tmp_path / "ratings.csv"
    movies = tmp_path / "movies.csv"
    ratings.write_text("", encoding="utf-8")
    movies.write_text("", encoding="utf-8")
    return ratings, movies


@pytest.fixture
def spark_mocks(mocker: MockerFixture) -> SimpleNamespace:
    return SimpleNamespace(
        create=mocker.patch.object(cli, "create_spark_session"),
        load_ratings=mocker.patch.object(cli, "load_ratings"),
        load_movies=mocker.patch.object(cli, "load_movies"),
        run=mocker.patch.object(cli, "run_pipeline"),
        save=mocker.patch.object(cli, "save_recommendations"),
    )


@pytest.fixture(autouse=True)
def pipeline_result(spark_mocks: SimpleNamespace) -> None:
    spark_mocks.run.return_value = (ALS_SAMPLE_REPORT, spark_mocks.run)


def test_main_prints_report_and_stops_spark(
    spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    ratings, movies = csv_paths

    code = cli.main([str(ratings), str(movies)])

    assert code == 0
    assert capsys.readouterr().out == format_report(ALS_SAMPLE_REPORT)
    spark_mocks.create.assert_called_once_with(cli.APP_NAME)
    spark = spark_mocks.create.return_value
    spark_mocks.load_ratings.assert_called_once_with(spark, str(ratings))
    spark_mocks.load_movies.assert_called_once_with(spark, str(movies))
    spark.stop.assert_called_once_with()
    spark_mocks.save.assert_not_called()


def test_main_default_run_uses_small_grid_with_default_blocks_and_seed(
    spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path]
) -> None:
    ratings, movies = csv_paths

    cli.main([str(ratings), str(movies)])

    spark_mocks.run.assert_called_once_with(
        spark_mocks.load_ratings.return_value,
        spark_mocks.load_movies.return_value,
        SMALL_GRID,
        DEFAULT_SEED,
    )
    assert SMALL_GRID.blocks == DEFAULT_BLOCKS


def test_main_course_grid_passes_course_grid(spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path]) -> None:
    ratings, movies = csv_paths

    cli.main([str(ratings), str(movies), "--course-grid"])

    assert spark_mocks.run.call_args.args[2] == COURSE_GRID


def test_main_blocks_and_seed_reach_run_pipeline(spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path]) -> None:
    ratings, movies = csv_paths

    cli.main([str(ratings), str(movies), "--blocks", "1", "--seed", "7"])

    tuning, seed = spark_mocks.run.call_args.args[2:]
    assert tuning.blocks == 1
    assert tuning.ranks == SMALL_GRID.ranks
    assert seed == 7


def test_main_with_output_saves_and_prints_saved_line_after_report(
    spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path], capsys: pytest.CaptureFixture[str]
) -> None:
    ratings, movies = csv_paths

    code = cli.main([str(ratings), str(movies), "--output", "out/recs"])

    assert code == 0
    saved_line = f"Saved {len(ALS_SAMPLE_REPORT.recommendations)} recommendations to out/recs\n"
    assert capsys.readouterr().out == format_report(ALS_SAMPLE_REPORT) + saved_line
    spark_mocks.save.assert_called_once_with(spark_mocks.run, "out/recs")
    spark_mocks.create.return_value.stop.assert_called_once_with()


def test_main_reads_arguments_from_sys_argv_by_default(
    spark_mocks: SimpleNamespace,
    csv_paths: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ratings, movies = csv_paths
    monkeypatch.setattr(sys, "argv", ["prog", str(ratings), str(movies)])

    assert cli.main() == 0
    assert capsys.readouterr().out == format_report(ALS_SAMPLE_REPORT)
    spark_mocks.run.assert_called_once()


def test_main_stops_spark_and_propagates_when_pipeline_fails(
    spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path]
) -> None:
    ratings, movies = csv_paths
    spark_mocks.run.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        cli.main([str(ratings), str(movies)])

    spark_mocks.create.return_value.stop.assert_called_once_with()


@pytest.mark.parametrize("missing_index", [0, 1])
def test_main_reports_missing_file_without_starting_spark(
    spark_mocks: SimpleNamespace,
    csv_paths: tuple[Path, Path],
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    missing_index: int,
) -> None:
    paths = [str(csv_paths[0]), str(csv_paths[1])]
    missing = tmp_path / "missing.csv"
    paths[missing_index] = str(missing)

    code = cli.main(paths)

    captured = capsys.readouterr()
    assert code == 1
    assert captured.err == f"error: input file not found: {missing}\n"
    assert captured.out == ""
    spark_mocks.create.assert_not_called()


@pytest.mark.parametrize("extra", [["--blocks", "0"], ["--blocks", "x"], ["--seed", "x"]])
def test_main_bad_option_is_a_usage_error(
    spark_mocks: SimpleNamespace, csv_paths: tuple[Path, Path], extra: list[str]
) -> None:
    ratings, movies = csv_paths

    with pytest.raises(SystemExit) as exit_info:
        cli.main([str(ratings), str(movies), *extra])

    assert exit_info.value.code == 2
    spark_mocks.create.assert_not_called()


def test_main_without_arguments_is_a_usage_error(spark_mocks: SimpleNamespace) -> None:
    with pytest.raises(SystemExit) as exit_info:
        cli.main([])

    assert exit_info.value.code == 2
    spark_mocks.create.assert_not_called()


def test_positive_int_parses_a_positive_integer() -> None:
    assert cli.positive_int("3") == 3
