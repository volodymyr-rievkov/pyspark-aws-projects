from pyspark_aws_projects.streaming.rows import to_word_counts
from tests.shared.factories.streaming import WordCountFactory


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
