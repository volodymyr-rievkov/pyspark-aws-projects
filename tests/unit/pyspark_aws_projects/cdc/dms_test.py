import pytest

from pyspark_aws_projects.cdc.dms import (
    CDC_MARKER,
    Delete,
    Insert,
    Update,
    apply_statement,
    changes_csv,
    load_csv,
    parse_statement,
    read_dump,
)
from pyspark_aws_projects.cdc.models import DELETE, INSERT, UPDATE, Person
from tests.shared.constants import (
    CDC_SAMPLE_CHANGES,
    CDC_SAMPLE_CHANGES_CSV,
    CDC_SAMPLE_DUMP,
    CDC_SAMPLE_LOAD,
    CDC_SAMPLE_LOAD_CSV,
)
from tests.shared.factories.cdc import ChangeFactory, PersonFactory

PERSON = PersonFactory.build()
INSERT_LINE = "INSERT INTO s.t VALUES (7,'Rosa Huff','Phoenix');"  # the PersonFactory default


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (INSERT_LINE, Insert(PERSON)),
        (
            INSERT_LINE.lower(),
            Insert(PersonFactory.build(full_name=PERSON.full_name.lower(), city=PERSON.city.lower())),
        ),
        (f"  {INSERT_LINE}  ", Insert(PERSON)),
        ("UPDATE s.t SET FullName = 'New' WHERE PersonId = 7;", Update(7, "full_name", "New")),
        ("update s.t set city = 'Rome' where personid = 7;", Update(7, "city", "Rome")),
        ("UPDATE s.t SET City = 'Rome' WHERE PersonId = 7;", Update(7, "city", "Rome")),
        ("DELETE FROM s.t WHERE PersonId = 10;", Delete(10)),
        ("delete from s.t where personid = 10;", Delete(10)),
    ],
)
def test_parse_statement_recognises_statements(line: str, expected: object) -> None:
    assert parse_statement(line) == expected


@pytest.mark.parametrize(
    "line",
    [
        "Select * from s.t",
        "",
        "   ",
        "CREATE SCHEMA s;",
        ");",
        "    PersonID int,",
        "UPDATE s.t SET Other = 'x' WHERE PersonId = 1;",
    ],
)
def test_parse_statement_ignores_other_lines(line: str) -> None:
    assert parse_statement(line) is None


def test_apply_insert_adds_the_row() -> None:
    table: dict[int, Person] = {}

    change = apply_statement(table, Insert(PERSON), 1)

    assert table == {PERSON.id: PERSON}
    assert change == ChangeFactory.build(op=INSERT, person=PERSON)


def test_apply_duplicate_insert_raises_with_the_line_number() -> None:
    table = {PERSON.id: PERSON}

    with pytest.raises(ValueError, match=f"line 5: duplicate id {PERSON.id}"):
        apply_statement(table, Insert(PERSON), 5)


@pytest.mark.parametrize(("field", "value"), [("full_name", "New Name"), ("city", "Rome")])
def test_apply_update_changes_the_field(field: str, value: str) -> None:
    table = {PERSON.id: PERSON}

    change = apply_statement(table, Update(PERSON.id, field, value), 1)

    updated = PersonFactory.build(**{field: value})
    assert table == {PERSON.id: updated}
    assert change == ChangeFactory.build(op=UPDATE, person=updated)


def test_apply_delete_removes_the_row() -> None:
    table = {PERSON.id: PERSON}

    change = apply_statement(table, Delete(PERSON.id), 1)

    assert table == {}
    assert change == ChangeFactory.build(op=DELETE, person=PERSON)


@pytest.mark.parametrize("statement", [Update(99, "city", "x"), Delete(99)])
def test_apply_on_a_missing_id_is_a_no_op(statement: Update | Delete) -> None:
    table = {PERSON.id: PERSON}

    assert apply_statement(table, statement, 1) is None
    assert table == {PERSON.id: PERSON}


def test_read_dump_sample() -> None:
    contents = read_dump(CDC_SAMPLE_DUMP)

    assert contents.load == CDC_SAMPLE_LOAD
    assert contents.changes == CDC_SAMPLE_CHANGES


def test_read_dump_without_marker_raises() -> None:
    with pytest.raises(ValueError, match="change marker not found: Commands for CDC"):
        read_dump(INSERT_LINE)


def test_read_dump_statements_before_the_marker_shape_the_load_only() -> None:
    text = """INSERT INTO s.t VALUES (7,'Rosa Huff','Phoenix');
INSERT INTO s.t VALUES (8,'Bob','Rome');
UPDATE s.t SET City = 'Oslo' WHERE PersonId = 8;
DELETE FROM s.t WHERE PersonId = 7;
Commands for CDC"""

    contents = read_dump(text)

    assert contents.load == [PersonFactory.build(id=8, full_name="Bob", city="Oslo")]
    assert contents.changes == []


def test_read_dump_sorts_the_load_by_id() -> None:
    text = """INSERT INTO s.t VALUES (9,'B','y');
INSERT INTO s.t VALUES (2,'A','x');
Commands for CDC"""

    assert [person.id for person in read_dump(text).load] == [2, 9]


def test_read_dump_reports_the_line_number_of_a_duplicate_after_the_marker() -> None:
    text = f"{INSERT_LINE}\n{CDC_MARKER}\n{INSERT_LINE}"

    with pytest.raises(ValueError, match="line 3: duplicate id"):
        read_dump(text)


def test_load_csv_sample() -> None:
    assert load_csv(CDC_SAMPLE_LOAD) == CDC_SAMPLE_LOAD_CSV


def test_changes_csv_sample() -> None:
    assert changes_csv(CDC_SAMPLE_CHANGES) == CDC_SAMPLE_CHANGES_CSV


def test_csv_quotes_a_name_with_a_comma() -> None:
    person = PersonFactory.build(full_name="Cy, Jr")

    assert load_csv([person]) == f'{person.id},"Cy, Jr",{person.city}\n'
    assert changes_csv([ChangeFactory.build(person=person)]) == f'I,{person.id},"Cy, Jr",{person.city}\n'


def test_csv_of_nothing_is_empty() -> None:
    assert load_csv([]) == ""
    assert changes_csv([]) == ""
