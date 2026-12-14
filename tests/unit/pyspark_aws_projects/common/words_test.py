from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

from pyspark_aws_projects.common.words import VALUE, WORD, WORD_SEPARATOR, count_words, to_word_counts
from tests.shared.factories.words import WordCountFactory

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


def test_to_word_counts_sorts_by_count_desc_then_word_asc() -> None:
    rows = [
        WordCountFactory.build_row(word="mic", count=1),
        WordCountFactory.build_row(word="Bag", count=1),
        WordCountFactory.build_row(word="Mic", count=3),
        WordCountFactory.build_row(word="Apple", count=2),
        WordCountFactory.build_row(word="Apple.", count=2),
    ]

    assert to_word_counts(rows) == [
        WordCountFactory.build(word="Mic", count=3),
        WordCountFactory.build(word="Apple", count=2),
        WordCountFactory.build(word="Apple.", count=2),
        WordCountFactory.build(word="Bag", count=1),
        WordCountFactory.build(word="mic", count=1),
    ]


def test_to_word_counts_empty() -> None:
    assert to_word_counts([]) == []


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
