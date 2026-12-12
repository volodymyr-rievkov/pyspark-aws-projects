from typing import TYPE_CHECKING, cast

import pytest

from pyspark_aws_projects.student_rdd.models import Student
from tests.shared.factories.student import StudentFactory
from tests.unit.mocks import FakeRDD

if TYPE_CHECKING:
    from pyspark import RDD


@pytest.fixture
def students() -> list[Student]:
    """Five students: 2 genders, 2 courses, marks 50 and 51 present."""
    return [
        StudentFactory.build(gender="Female", course="DB", age=20, marks=50),
        StudentFactory.build(gender="Female", course="OOP", age=22, marks=51),
        StudentFactory.build(gender="Male", course="DB", age=30, marks=80),
        StudentFactory.build(gender="Male", course="OOP", age=28, marks=40),
        StudentFactory.build(gender="Female", course="DB", age=26, marks=90),
    ]


@pytest.fixture
def fake_students(students: list[Student]) -> FakeRDD[Student]:
    return FakeRDD(students)


@pytest.fixture
def student_rdd(fake_students: FakeRDD[Student]) -> "RDD[Student]":
    return cast("RDD[Student]", fake_students)


@pytest.fixture
def empty_student_rdd() -> "RDD[Student]":
    return cast("RDD[Student]", FakeRDD[Student]([]))
