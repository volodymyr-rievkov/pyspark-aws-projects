from collections.abc import Callable, Mapping
from dataclasses import astuple
from pathlib import Path

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from pyspark_aws_projects.cdc.changes import to_op_counts
from pyspark_aws_projects.cdc.merge import (
    CHANGE_SCHEMA,
    PERSON_SCHEMA,
    apply_changes,
    count_missing_ids,
    count_ops,
    read_snapshot,
    read_source,
    write_snapshot,
)
from pyspark_aws_projects.cdc.models import OpCounts, Person
from tests.shared.constants import (
    CDC_EDGE_CHANGES_CSV,
    CDC_EDGE_CURRENT_CSV,
    CDC_EDGE_OP_COUNTS,
    CDC_EDGE_RESULT,
    CDC_SAMPLE_CHANGES_CSV,
    CDC_SAMPLE_LOAD_CSV,
    CDC_SAMPLE_RESULT,
    CDC_SAMPLE_SNAPSHOT_CSV,
)

TextFolder = Callable[[Mapping[str, bytes]], Path]

SOURCE = "s3://bucket/key.csv"
Dataset = tuple[str, str, list[Person], OpCounts]  # current CSV, changes CSV, result, op counts
SAMPLE: Dataset = (CDC_SAMPLE_LOAD_CSV, CDC_SAMPLE_CHANGES_CSV, CDC_SAMPLE_RESULT, OpCounts(3, 2, 1))
EDGE: Dataset = (CDC_EDGE_CURRENT_CSV, CDC_EDGE_CHANGES_CSV, CDC_EDGE_RESULT, CDC_EDGE_OP_COUNTS)
DATASETS = pytest.mark.parametrize("dataset", [SAMPLE, EDGE], ids=["sample", "edge"])


def _frames(
    spark: SparkSession, text_folder: TextFolder, current_csv: str, changes_csv: str
) -> tuple[DataFrame, DataFrame]:
    folder = text_folder({"current/in.csv": current_csv.encode(), "changes/in.csv": changes_csv.encode()})
    return (
        read_source(spark, str(folder / "current"), PERSON_SCHEMA),
        read_source(spark, str(folder / "changes"), CHANGE_SCHEMA),
    )


def _people(frame: DataFrame) -> list[tuple[int, str, str]]:
    return sorted(tuple(row) for row in frame.collect())


def _expected(people: list[Person]) -> list[tuple[int, str, str]]:
    return [astuple(person) for person in people]


@DATASETS
def test_apply_changes_gives_the_expected_rows(spark: SparkSession, text_folder: TextFolder, dataset: Dataset) -> None:
    current_csv, changes_csv, result, _ = dataset
    current, changes = _frames(spark, text_folder, current_csv, changes_csv)

    assert _people(apply_changes(current, changes)) == _expected(result)


@DATASETS
def test_applying_the_changes_twice_equals_once(spark: SparkSession, text_folder: TextFolder, dataset: Dataset) -> None:
    current_csv, changes_csv, result, _ = dataset
    current, changes = _frames(spark, text_folder, current_csv, changes_csv)

    twice = apply_changes(apply_changes(current, changes), changes)

    assert _people(twice) == _expected(result)


@DATASETS
def test_count_ops_feeds_to_op_counts(spark: SparkSession, text_folder: TextFolder, dataset: Dataset) -> None:
    current_csv, changes_csv, _, op_counts = dataset
    _, changes = _frames(spark, text_folder, current_csv, changes_csv)

    assert to_op_counts(count_ops(changes), SOURCE) == op_counts


def test_no_changes_leave_the_current_rows_unchanged(spark: SparkSession, text_folder: TextFolder) -> None:
    current, changes = _frames(spark, text_folder, CDC_SAMPLE_LOAD_CSV, "")

    assert _people(apply_changes(current, changes)) == _people(current)
    assert to_op_counts(count_ops(changes), SOURCE) == OpCounts(0, 0, 0)


def test_count_missing_ids_counts_the_empty_id_fields(spark: SparkSession, text_folder: TextFolder) -> None:
    current, _ = _frames(spark, text_folder, "1,Ann,Oslo\n,Bob,Rome\n", "")

    assert count_missing_ids(current) == 1


def _part_files(folder: Path) -> list[Path]:
    return sorted(folder.glob("part-*.csv"))


def test_write_snapshot_writes_one_sorted_part_file(
    spark: SparkSession, text_folder: TextFolder, tmp_path: Path
) -> None:
    current, changes = _frames(spark, text_folder, CDC_SAMPLE_LOAD_CSV, CDC_SAMPLE_CHANGES_CSV)
    target = tmp_path / "snapshot"

    write_snapshot(apply_changes(current, changes), str(target))

    parts = _part_files(target)
    assert [part.read_text(encoding="utf-8") for part in parts] == [CDC_SAMPLE_SNAPSHOT_CSV]


def test_write_snapshot_of_an_empty_frame_is_header_only(
    spark: SparkSession, text_folder: TextFolder, tmp_path: Path
) -> None:
    current, _ = _frames(spark, text_folder, "", "")
    target = tmp_path / "snapshot"

    write_snapshot(current, str(target))

    assert [part.read_text(encoding="utf-8") for part in _part_files(target)] == ["id,full_name,city\n"]


def test_write_snapshot_refuses_an_existing_folder(
    spark: SparkSession, text_folder: TextFolder, tmp_path: Path
) -> None:
    current, _ = _frames(spark, text_folder, CDC_SAMPLE_LOAD_CSV, "")
    target = tmp_path / "snapshot"
    write_snapshot(current, str(target))

    with pytest.raises(AnalysisException) as error:
        write_snapshot(current, str(target))

    assert "PATH_ALREADY_EXISTS" in str(error.value)


def test_read_snapshot_round_trips_the_written_folder(
    spark: SparkSession, text_folder: TextFolder, tmp_path: Path
) -> None:
    current, changes = _frames(spark, text_folder, CDC_SAMPLE_LOAD_CSV, CDC_SAMPLE_CHANGES_CSV)
    target = tmp_path / "snapshot"
    write_snapshot(apply_changes(current, changes), str(target))

    assert _people(read_snapshot(spark, str(target))) == _expected(CDC_SAMPLE_RESULT)
