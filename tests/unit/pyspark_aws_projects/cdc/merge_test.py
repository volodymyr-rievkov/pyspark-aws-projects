from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

from pyspark_aws_projects.cdc.merge import (
    CHANGE_SCHEMA,
    COUNT,
    FULL_NAME,
    ID,
    OP,
    PERSON_COLUMNS,
    PERSON_SCHEMA,
    RANK,
    SEQ,
    apply_changes,
    count_missing_ids,
    count_ops,
    read_snapshot,
    read_source,
    write_snapshot,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

PATH = "some/path"


def test_schemas_list_the_columns_in_file_order() -> None:
    assert PERSON_SCHEMA.fieldNames() == [ID, FULL_NAME, "city"]
    assert CHANGE_SCHEMA.fieldNames() == [OP, ID, FULL_NAME, "city"]
    assert PERSON_COLUMNS == (ID, FULL_NAME, "city")
    assert COUNT == "count"


def test_read_source_reads_with_the_schema_in_failfast_mode(spark_mock: MagicMock) -> None:
    result = read_source(cast("SparkSession", spark_mock), PATH, CHANGE_SCHEMA)

    spark_mock.read.schema.assert_called_once_with(CHANGE_SCHEMA)
    reader = spark_mock.read.schema.return_value
    reader.option.assert_called_once_with("mode", "FAILFAST")
    reader.option.return_value.csv.assert_called_once_with(PATH)
    assert result is reader.option.return_value.csv.return_value


def test_read_snapshot_reads_the_header_with_the_person_schema(spark_mock: MagicMock) -> None:
    result = read_snapshot(cast("SparkSession", spark_mock), PATH)

    spark_mock.read.schema.assert_called_once_with(PERSON_SCHEMA)
    reader = spark_mock.read.schema.return_value
    reader.option.assert_called_once_with("mode", "FAILFAST")
    reader.option.return_value.option.assert_called_once_with("header", True)
    reader.option.return_value.option.return_value.csv.assert_called_once_with(PATH)
    assert result is reader.option.return_value.option.return_value.csv.return_value


def test_apply_changes_keeps_the_newest_change_per_id_then_anti_joins_and_unions(
    frame: MagicMock, functions: MagicMock, window: MagicMock
) -> None:
    changes = MagicMock(name="changes")
    latest = changes.withColumn.return_value.withColumn.return_value.filter.return_value
    functions.col.return_value.__eq__.return_value = "rank-is-one"
    functions.col.return_value.__ne__.return_value = "op-is-not-delete"

    result = apply_changes(cast("DataFrame", frame), cast("DataFrame", changes))

    changes.withColumn.assert_called_once_with(SEQ, functions.monotonically_increasing_id.return_value)
    window.partitionBy.assert_called_once_with(ID)
    window.partitionBy.return_value.orderBy.assert_called_once_with(functions.col.return_value.desc.return_value)
    functions.row_number.return_value.over.assert_called_once_with(window.partitionBy.return_value.orderBy.return_value)
    changes.withColumn.return_value.withColumn.assert_called_once_with(
        RANK, functions.row_number.return_value.over.return_value
    )
    changes.withColumn.return_value.withColumn.return_value.filter.assert_called_once_with("rank-is-one")
    frame.join.assert_called_once_with(latest, ID, "left_anti")
    latest.filter.assert_called_once_with("op-is-not-delete")
    latest.filter.return_value.select.assert_called_once_with(*PERSON_COLUMNS)
    frame.join.return_value.unionByName.assert_called_once_with(latest.filter.return_value.select.return_value)
    assert result is frame.join.return_value.unionByName.return_value


def test_count_ops_collects_the_rows_per_op(frame: MagicMock) -> None:
    result = count_ops(cast("DataFrame", frame))

    frame.groupBy.assert_called_once_with(OP)
    frame.groupBy.return_value.count.assert_called_once_with()
    assert result is frame.groupBy.return_value.count.return_value.collect.return_value


def test_count_missing_ids_counts_the_null_ids(frame: MagicMock, functions: MagicMock) -> None:
    result = count_missing_ids(cast("DataFrame", frame))

    functions.col.assert_called_once_with(ID)
    frame.filter.assert_called_once_with(functions.col.return_value.isNull.return_value)
    assert result is frame.filter.return_value.count.return_value


def test_write_snapshot_writes_one_sorted_part_with_a_header(frame: MagicMock) -> None:
    write_snapshot(cast("DataFrame", frame), PATH)

    frame.repartition.assert_called_once_with(1)
    frame.repartition.return_value.sortWithinPartitions.assert_called_once_with(ID)
    writer = frame.repartition.return_value.sortWithinPartitions.return_value.write
    writer.option.assert_called_once_with("header", True)
    writer.option.return_value.csv.assert_called_once_with(PATH)
