import csv
import io
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

from pyspark_aws_projects.cdc.models import DELETE, INSERT, UPDATE, Change, Person

CDC_MARKER = "Commands for CDC"
TABLE_PREFIX = "ahmad_schema/Persons/"
LOAD_FILE = "LOAD00000001.csv"
CHANGES_FILE = "20260101-000000000.csv"
COLUMNS = {"fullname": "full_name", "city": "city"}  # SQL column (lower case) -> Person field

_INSERT = re.compile(r"INSERT INTO \w+\.\w+ VALUES \((\d+),'([^']*)','([^']*)'\);", re.IGNORECASE)
_UPDATE = re.compile(r"UPDATE \w+\.\w+ SET (FullName|City) = '([^']*)' WHERE PersonId = (\d+);", re.IGNORECASE)
_DELETE = re.compile(r"DELETE FROM \w+\.\w+ WHERE PersonId = (\d+);", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class Insert:
    person: Person


@dataclass(frozen=True, slots=True)
class Update:
    id: int
    field: str  # a COLUMNS value
    value: str


@dataclass(frozen=True, slots=True)
class Delete:
    id: int


type Statement = Insert | Update | Delete


@dataclass(frozen=True, slots=True)
class DumpContents:
    load: list[Person]  # ordered by id
    changes: list[Change]  # statement order


def parse_statement(line: str) -> Statement | None:
    """Parse one SQL line into a statement, or None when it is not one of the three kinds."""
    text = line.strip()
    if match := _INSERT.fullmatch(text):
        return Insert(Person(int(match[1]), match[2], match[3]))
    if match := _UPDATE.fullmatch(text):
        return Update(int(match[3]), COLUMNS[match[1].lower()], match[2])
    if match := _DELETE.fullmatch(text):
        return Delete(int(match[1]))
    return None


def apply_statement(table: dict[int, Person], statement: Statement, line_number: int) -> Change | None:
    """Apply a statement to the table; return the change row DMS would write, None for a no-op."""
    match statement:
        case Insert(person):
            if person.id in table:
                raise ValueError(f"line {line_number}: duplicate id {person.id}")  # noqa: TRY003
            table[person.id] = person
            return Change(INSERT, person)
        case Update(id=id_, field=field, value=value) if id_ in table:
            fields: dict[str, Any] = {field: value}
            table[id_] = replace(table[id_], **fields)
            return Change(UPDATE, table[id_])
        case Delete(id=id_) if id_ in table:
            return Change(DELETE, table.pop(id_))
    return None


def _apply_lines(table: dict[int, Person], lines: Iterable[str], first_line: int) -> list[Change]:
    changes = []
    for number, line in enumerate(lines, start=first_line):
        statement = parse_statement(line)
        change = apply_statement(table, statement, number) if statement else None
        if change:
            changes.append(change)
    return changes


def read_dump(text: str) -> DumpContents:
    """Replay a dump: the lines before the marker build the table, the lines after it are changes."""
    lines = text.splitlines()
    marker = next((index for index, line in enumerate(lines) if CDC_MARKER in line), None)
    if marker is None:
        raise ValueError(f"change marker not found: {CDC_MARKER}")  # noqa: TRY003
    table: dict[int, Person] = {}
    _apply_lines(table, lines[:marker], 1)
    load = sorted(table.values(), key=lambda person: person.id)
    return DumpContents(load, _apply_lines(table, lines[marker + 1 :], marker + 2))


def _render(rows: Iterable[Sequence[object]]) -> str:
    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerows(rows)
    return buffer.getvalue()


def load_csv(persons: Sequence[Person]) -> str:
    """Render rows `id,full_name,city` without a header."""
    return _render((person.id, person.full_name, person.city) for person in persons)


def changes_csv(changes: Sequence[Change]) -> str:
    """Render rows `op,id,full_name,city` without a header."""
    return _render((c.op, c.person.id, c.person.full_name, c.person.city) for c in changes)
