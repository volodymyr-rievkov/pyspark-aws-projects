import pytest

from pyspark_aws_projects.common.table import EMPTY, format_table


def test_no_rows_gives_placeholder() -> None:
    assert format_table(["A", "B"], []) == [EMPTY]


def test_first_column_left_others_right_by_default() -> None:
    lines = format_table(["Name", "N"], [["ab", "1"], ["c", "22"]])

    assert lines == ["Name   N", "ab     1", "c     22"]


def test_widths_follow_longest_cell_including_header() -> None:
    lines = format_table(["Department", "Count"], [["HR", "3"]])

    assert lines == ["Department  Count", "HR              3"]


def test_left_aligned_two_columns() -> None:
    lines = format_table(["ID", "Name", "Bonus"], [["1", "Al", "5"], ["22", "Bo Bo", "10"]], left_aligned=2)

    assert lines == ["ID  Name   Bonus", "1   Al         5", "22  Bo Bo     10"]


def test_left_aligned_last_column_has_no_trailing_spaces() -> None:
    lines = format_table(["K", "Text"], [["a", "long text"], ["b", "x"]], left_aligned=2)

    assert lines == ["K  Text", "a  long text", "b  x"]
    assert all(line == line.rstrip() for line in lines)


def test_row_of_wrong_length_raises() -> None:
    with pytest.raises(ValueError, match="argument"):
        format_table(["A", "B"], [["only"]])
