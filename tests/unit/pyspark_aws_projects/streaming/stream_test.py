from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import pytest

from pyspark_aws_projects.streaming.models import WordCountReport
from pyspark_aws_projects.streaming.schema import COUNT, VALUE, WORD, WORD_SEPARATOR
from pyspark_aws_projects.streaming.stream import (
    MEMORY_TABLE,
    WATCH_TRIGGER,
    count_once,
    count_words,
    read_lines,
    watch,
)
from tests.shared.factories.streaming import WordCountFactory

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

CHECKPOINT = "checkpoint-dir"


def _once_query(frame: MagicMock) -> MagicMock:
    writer = frame.writeStream.outputMode.return_value
    return cast("MagicMock", writer.format.return_value.queryName.return_value.trigger.return_value.start.return_value)


def test_read_lines_returns_the_streaming_text_reader(spark_mock: MagicMock) -> None:
    result = read_lines(cast("SparkSession", spark_mock), "in")

    spark_mock.readStream.text.assert_called_once_with("in")
    assert result is spark_mock.readStream.text.return_value


def test_count_words_splits_explodes_filters_groups_and_counts(frame: MagicMock, functions: MagicMock) -> None:
    exploded = frame.select.return_value
    counted = exploded.filter.return_value.groupBy.return_value.count.return_value
    not_empty = functions.col.return_value.__ne__.return_value = MagicMock(name="not_empty")

    result = count_words(cast("DataFrame", frame))

    functions.col.assert_any_call(VALUE)
    functions.split.assert_called_once_with(functions.col.return_value, WORD_SEPARATOR)
    functions.explode.assert_called_once_with(functions.split.return_value)
    functions.explode.return_value.alias.assert_called_once_with(WORD)
    frame.select.assert_called_once_with(functions.explode.return_value.alias.return_value)
    functions.col.assert_any_call(WORD)
    functions.col.return_value.__ne__.assert_called_once_with("")
    exploded.filter.assert_called_once_with(not_empty)
    exploded.filter.return_value.groupBy.assert_called_once_with(WORD)
    assert result is counted


def test_count_once_without_checkpoint_chains_the_memory_writer(spark_mock: MagicMock, frame: MagicMock) -> None:
    query = _once_query(frame)
    query.recentProgress = [SimpleNamespace(numInputRows=4), SimpleNamespace(numInputRows=1)]
    spark_mock.table.return_value.collect.return_value = [
        WordCountFactory.build_row(word="mic", count=1),
        WordCountFactory.build_row(word="Mic", count=3),
    ]

    report = count_once(cast("SparkSession", spark_mock), cast("DataFrame", frame), None)

    frame.writeStream.outputMode.assert_called_once_with("complete")
    writer = frame.writeStream.outputMode.return_value
    writer.option.assert_not_called()
    writer.format.assert_called_once_with("memory")
    writer.format.return_value.queryName.assert_called_once_with(MEMORY_TABLE)
    writer.format.return_value.queryName.return_value.trigger.assert_called_once_with(availableNow=True)
    query.awaitTermination.assert_called_once_with()
    spark_mock.table.assert_called_once_with(MEMORY_TABLE)
    spark_mock.catalog.dropTempView.assert_called_once_with(MEMORY_TABLE)
    assert report == WordCountReport(
        lines_read=5,
        counts=[WordCountFactory.build(word="Mic", count=3), WordCountFactory.build(word="mic", count=1)],
    )


def test_count_once_with_checkpoint_sets_the_location_after_the_output_mode(
    spark_mock: MagicMock, frame: MagicMock
) -> None:
    query = _once_query_with_checkpoint(frame)
    query.recentProgress = []
    spark_mock.table.return_value.collect.return_value = []

    report = count_once(cast("SparkSession", spark_mock), cast("DataFrame", frame), CHECKPOINT)

    frame.writeStream.outputMode.assert_called_once_with("complete")
    frame.writeStream.outputMode.return_value.option.assert_called_once_with("checkpointLocation", CHECKPOINT)
    assert report == WordCountReport(lines_read=0, counts=[])


def _once_query_with_checkpoint(frame: MagicMock) -> MagicMock:
    writer = frame.writeStream.outputMode.return_value.option.return_value
    return cast("MagicMock", writer.format.return_value.queryName.return_value.trigger.return_value.start.return_value)


def test_count_once_drops_the_view_when_collect_fails(spark_mock: MagicMock, frame: MagicMock) -> None:
    _once_query(frame)
    spark_mock.table.return_value.collect.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        count_once(cast("SparkSession", spark_mock), cast("DataFrame", frame), None)

    spark_mock.catalog.dropTempView.assert_called_once_with(MEMORY_TABLE)


def _watch_query(frame: MagicMock, functions: MagicMock) -> MagicMock:
    ordered = frame.orderBy.return_value
    writer = ordered.writeStream.outputMode.return_value
    return cast(
        "MagicMock",
        writer.format.return_value.option.return_value.trigger.return_value.start.return_value,
    )


def test_watch_without_checkpoint_orders_prints_and_stops(frame: MagicMock, functions: MagicMock) -> None:
    query = _watch_query(frame, functions)

    watch(cast("DataFrame", frame), None, 7)

    functions.col.assert_any_call(COUNT)
    functions.col.assert_any_call(WORD)
    functions.col.return_value.desc.assert_called_once_with()
    functions.col.return_value.asc.assert_called_once_with()
    frame.orderBy.assert_called_once_with(
        functions.col.return_value.desc.return_value, functions.col.return_value.asc.return_value
    )
    ordered = frame.orderBy.return_value
    ordered.writeStream.outputMode.assert_called_once_with("complete")
    writer = ordered.writeStream.outputMode.return_value
    writer.option.assert_not_called()
    writer.format.assert_called_once_with("console")
    writer.format.return_value.option.assert_called_once_with("truncate", False)
    writer.format.return_value.option.return_value.trigger.assert_called_once_with(processingTime=WATCH_TRIGGER)
    query.awaitTermination.assert_called_once_with(7)
    query.stop.assert_called_once_with()


def test_watch_with_checkpoint_and_no_timeout_waits_forever(frame: MagicMock, functions: MagicMock) -> None:
    ordered = frame.orderBy.return_value
    writer = ordered.writeStream.outputMode.return_value.option.return_value
    query = writer.format.return_value.option.return_value.trigger.return_value.start.return_value

    watch(cast("DataFrame", frame), CHECKPOINT, None)

    ordered.writeStream.outputMode.return_value.option.assert_called_once_with("checkpointLocation", CHECKPOINT)
    query.awaitTermination.assert_called_once_with(None)
    query.stop.assert_called_once_with()


def test_watch_stops_the_query_when_waiting_fails(frame: MagicMock, functions: MagicMock) -> None:
    query = _watch_query(frame, functions)
    query.awaitTermination.side_effect = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        watch(cast("DataFrame", frame), None, None)

    query.stop.assert_called_once_with()
