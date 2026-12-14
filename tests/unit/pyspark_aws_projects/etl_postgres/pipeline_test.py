from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock, call

import pytest
from pyspark.sql import Row

from pyspark_aws_projects.common.words import COUNT, WORD
from pyspark_aws_projects.etl_postgres.pipeline import (
    DEFAULT_TOP,
    JDBC_DRIVER,
    JDBC_PACKAGE,
    SAVE_MODES,
    SPARK_CONFIG,
    read_lines,
    save_counts,
    summarize,
)
from pyspark_aws_projects.etl_postgres.summary import DISTINCT, TOTAL
from tests.shared.constants import ETL_SAMPLE_SUMMARY
from tests.shared.factories.etl_postgres import PostgresSettingsFactory
from tests.shared.factories.words import WordCountFactory

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

TOP = 3


def test_constants() -> None:
    assert JDBC_DRIVER == "org.postgresql.Driver"
    assert JDBC_PACKAGE == "org.postgresql:postgresql:42.7.15"
    assert SPARK_CONFIG == {"spark.jars.packages": JDBC_PACKAGE}
    assert SAVE_MODES == ("overwrite", "append")
    assert DEFAULT_TOP == 10


def test_read_lines_returns_the_text_reader(spark_mock: MagicMock) -> None:
    result = read_lines(cast("SparkSession", spark_mock), "in.txt")

    spark_mock.read.text.assert_called_once_with("in.txt")
    assert result is spark_mock.read.text.return_value


def test_summarize_aggregates_orders_and_builds_the_summary(frame: MagicMock, functions: MagicMock) -> None:
    lines = MagicMock(name="lines")
    lines.count.return_value = ETL_SAMPLE_SUMMARY.lines_read
    frame.agg.return_value.collect.return_value = [
        Row(**{TOTAL: ETL_SAMPLE_SUMMARY.total_words, DISTINCT: ETL_SAMPLE_SUMMARY.distinct_words})
    ]
    limited = frame.orderBy.return_value.limit.return_value
    limited.collect.return_value = [
        WordCountFactory.build_row(word=item.word, count=item.count) for item in reversed(ETL_SAMPLE_SUMMARY.top)
    ]

    result = summarize(lines, cast("DataFrame", frame), TOP)

    functions.sum.assert_called_once_with(COUNT)
    functions.sum.return_value.alias.assert_called_once_with(TOTAL)
    functions.lit.assert_called_once_with(1)
    functions.count.assert_called_once_with(functions.lit.return_value)
    functions.count.return_value.alias.assert_called_once_with(DISTINCT)
    frame.agg.assert_called_once_with(
        functions.sum.return_value.alias.return_value, functions.count.return_value.alias.return_value
    )
    assert functions.col.call_args_list == [call(COUNT), call(WORD)]
    frame.orderBy.assert_called_once_with(
        functions.col.return_value.desc.return_value, functions.col.return_value.asc.return_value
    )
    frame.orderBy.return_value.limit.assert_called_once_with(TOP)
    limited.collect.assert_called_once_with()
    lines.count.assert_called_once_with()
    assert result == ETL_SAMPLE_SUMMARY


@pytest.mark.parametrize("mode", SAVE_MODES)
def test_save_counts_chains_the_jdbc_writer(frame: MagicMock, mode: str) -> None:
    settings = PostgresSettingsFactory.build()

    save_counts(cast("DataFrame", frame), settings, mode)

    writer = frame.write.format
    writer.assert_called_once_with("jdbc")
    options = writer.return_value
    chain = [
        ("driver", JDBC_DRIVER),
        ("url", settings.url),
        ("dbtable", settings.table),
        ("user", settings.user),
        ("password", settings.password),
        ("truncate", "true"),
    ]
    for name, value in chain:
        options.option.assert_called_once_with(name, value)
        options = options.option.return_value
    options.mode.assert_called_once_with(mode)
    options.mode.return_value.save.assert_called_once_with()
