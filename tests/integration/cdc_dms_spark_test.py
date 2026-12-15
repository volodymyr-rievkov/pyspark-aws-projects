from collections.abc import Callable, Mapping
from dataclasses import astuple
from pathlib import Path

import pytest
from py4j.protocol import Py4JJavaError  # type: ignore[import-untyped]
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from pyspark_aws_projects.cdc.dms import changes_csv, load_csv
from pyspark_aws_projects.cdc.merge import CHANGE_SCHEMA, PERSON_SCHEMA, read_source
from tests.shared.constants import CDC_SAMPLE_CHANGES, CDC_SAMPLE_LOAD
from tests.shared.factories.cdc import ChangeFactory, PersonFactory

TextFolder = Callable[[Mapping[str, bytes]], Path]

MALFORMED = "MALFORMED_RECORD_IN_PARSING"


def test_load_csv_is_read_as_typed_person_rows(spark: SparkSession, text_folder: TextFolder) -> None:
    folder = text_folder({"load.csv": load_csv(CDC_SAMPLE_LOAD).encode()})

    frame = read_source(spark, str(folder), PERSON_SCHEMA)

    assert dict(frame.dtypes)["id"] == "int"
    assert sorted(tuple(row) for row in frame.collect()) == [astuple(person) for person in CDC_SAMPLE_LOAD]


def test_changes_csv_is_read_as_op_and_person_rows(spark: SparkSession, text_folder: TextFolder) -> None:
    folder = text_folder({"changes.csv": changes_csv(CDC_SAMPLE_CHANGES).encode()})

    frame = read_source(spark, str(folder), CHANGE_SCHEMA)

    assert [tuple(row) for row in frame.collect()] == [
        (change.op, *astuple(change.person)) for change in CDC_SAMPLE_CHANGES
    ]


def test_a_name_with_a_comma_survives_the_round_trip(spark: SparkSession, text_folder: TextFolder) -> None:
    person = PersonFactory.build(full_name="Cy, Jr")
    change = ChangeFactory.build(person=person)
    folder = text_folder({"load.csv": load_csv([person]).encode(), "changes.csv": changes_csv([change]).encode()})

    loaded = read_source(spark, str(folder / "load.csv"), PERSON_SCHEMA)
    changed = read_source(spark, str(folder / "changes.csv"), CHANGE_SCHEMA)

    assert [tuple(row) for row in loaded.collect()] == [astuple(person)]
    assert [tuple(row) for row in changed.collect()] == [(change.op, *astuple(person))]


@pytest.mark.parametrize(
    ("line", "schema"),
    [
        ("7,Rosa Huff,Phoenix\n", CHANGE_SCHEMA),
        ("I,7,Rosa Huff,Phoenix\n", PERSON_SCHEMA),
        ("x,Ann,Oslo\n", PERSON_SCHEMA),
    ],
)
def test_a_malformed_line_fails_the_read(
    spark: SparkSession, text_folder: TextFolder, line: str, schema: StructType
) -> None:
    frame = read_source(spark, str(text_folder({"bad.csv": line.encode()})), schema)

    with pytest.raises(Py4JJavaError) as error:
        frame.collect()

    assert MALFORMED in str(error.value)
