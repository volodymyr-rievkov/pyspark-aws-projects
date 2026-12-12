import pytest

from pyspark_aws_projects.student_rdd.parsing import (
    FIELD_COUNT,
    HEADER,
    MalformedRowError,
    is_data_line,
    parse_line,
)
from tests.shared.factories.student import StudentFactory


@pytest.mark.parametrize("line", [HEADER, f"  {HEADER}  ", f"{HEADER}\r", f"{HEADER}\r\n"])
def test_is_data_line_skips_header(line: str) -> None:
    assert not is_data_line(line)


@pytest.mark.parametrize("line", ["", "   ", "\t", "\r", "\r\n"])
def test_is_data_line_skips_blank_lines(line: str) -> None:
    assert not is_data_line(line)


def test_is_data_line_keeps_data_line() -> None:
    assert is_data_line(StudentFactory.build_line())


def test_parse_line_builds_student_and_keeps_roll_leading_zero() -> None:
    student = StudentFactory.build(roll="02984")

    parsed = parse_line(StudentFactory.build_line(roll="02984"))

    assert parsed == student
    assert parsed.roll == "02984"


def test_parse_line_strips_line_ending() -> None:
    assert parse_line(StudentFactory.build_line() + "\r\n") == StudentFactory.build()


def test_parse_line_keeps_spaces_inside_fields() -> None:
    parsed = parse_line(StudentFactory.build_line(name="Ann Maria Lee"))

    assert parsed.name == "Ann Maria Lee"


@pytest.mark.parametrize("count", [FIELD_COUNT - 1, FIELD_COUNT + 1, 1])
def test_parse_line_rejects_wrong_field_count(count: int) -> None:
    line = ",".join(["x"] * count)

    with pytest.raises(MalformedRowError, match=f"expected 7 fields, got {count}: ") as error:
        parse_line(line)

    assert repr(line) in str(error.value)


def test_parse_line_rejects_empty_line() -> None:
    with pytest.raises(MalformedRowError, match="expected 7 fields, got 1"):
        parse_line("")


@pytest.mark.parametrize(("field", "raw"), [("age", "abc"), ("marks", "9.5"), ("marks", ""), ("age", "x1")])
def test_parse_line_rejects_non_integer(field: str, raw: str) -> None:
    line = StudentFactory.build_line(**{field: raw})

    with pytest.raises(MalformedRowError, match=f"invalid integer in field '{field}': ") as error:
        parse_line(line)

    assert isinstance(error.value.__cause__, ValueError)
    assert repr(line) in str(error.value)


def test_malformed_row_error_is_a_value_error() -> None:
    assert issubclass(MalformedRowError, ValueError)
    assert str(MalformedRowError("why", "the,line")) == "why: 'the,line'"
