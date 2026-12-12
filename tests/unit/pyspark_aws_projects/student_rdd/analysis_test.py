from typing import TYPE_CHECKING, cast

import pytest
from pytest_mock import MockerFixture

from pyspark_aws_projects.student_rdd.analysis import (
    average_age_by_gender,
    average_marks_per_course,
    count_passed_failed,
    count_students,
    count_students_per_course,
    load_students,
    marks_range_per_course,
    total_marks_by_gender,
    total_marks_per_course,
)
from pyspark_aws_projects.student_rdd.models import Student
from pyspark_aws_projects.student_rdd.parsing import HEADER
from tests.shared.factories.student import StudentFactory
from tests.unit.mocks import FakeRDD

if TYPE_CHECKING:
    from pyspark import RDD


def test_count_students(student_rdd: "RDD[Student]", students: list[Student]) -> None:
    assert count_students(student_rdd) == len(students)


def test_total_marks_by_gender(student_rdd: "RDD[Student]") -> None:
    assert total_marks_by_gender(student_rdd) == {"Female": 191, "Male": 120}


def test_count_passed_failed_treats_50_as_failed(student_rdd: "RDD[Student]") -> None:
    assert count_passed_failed(student_rdd) == (3, 2)


def test_count_students_per_course(student_rdd: "RDD[Student]") -> None:
    assert count_students_per_course(student_rdd) == {"DB": 3, "OOP": 2}


def test_total_marks_per_course(student_rdd: "RDD[Student]") -> None:
    assert total_marks_per_course(student_rdd) == {"DB": 220, "OOP": 91}


def test_average_marks_per_course(student_rdd: "RDD[Student]") -> None:
    result = average_marks_per_course(student_rdd)

    assert result == {"DB": pytest.approx(220 / 3), "OOP": pytest.approx(45.5)}


def test_marks_range_per_course(student_rdd: "RDD[Student]") -> None:
    assert marks_range_per_course(student_rdd) == {"DB": (50, 90), "OOP": (40, 51)}


def test_average_age_by_gender(student_rdd: "RDD[Student]") -> None:
    result = average_age_by_gender(student_rdd)

    assert result == {"Female": pytest.approx(68 / 3), "Male": pytest.approx(29.0)}


def test_empty_rdd_gives_zeros_and_empty_mappings(empty_student_rdd: "RDD[Student]") -> None:
    assert count_students(empty_student_rdd) == 0
    assert count_passed_failed(empty_student_rdd) == (0, 0)
    assert total_marks_by_gender(empty_student_rdd) == {}
    assert count_students_per_course(empty_student_rdd) == {}
    assert total_marks_per_course(empty_student_rdd) == {}
    assert average_marks_per_course(empty_student_rdd) == {}
    assert marks_range_per_course(empty_student_rdd) == {}
    assert average_age_by_gender(empty_student_rdd) == {}


def test_load_students_skips_header_and_blank_lines(mocker: MockerFixture) -> None:
    first = StudentFactory.build(name="Ann Lee")
    second = StudentFactory.build(name="Bob Roe", gender="Male", marks=41)
    lines = [
        HEADER,
        "",
        StudentFactory.build_line(name=first.name),
        "   ",
        StudentFactory.build_line(name=second.name, gender="Male", marks=41),
    ]
    sc = mocker.MagicMock()
    sc.textFile.return_value = FakeRDD(lines)

    loaded = cast("FakeRDD[Student]", load_students(sc, "some/path.csv"))

    assert loaded._items == [first, second]
    sc.textFile.assert_called_once_with("some/path.csv")
