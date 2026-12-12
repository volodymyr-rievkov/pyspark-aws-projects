import ast
import inspect

import pytest

from pyspark_aws_projects.student_rdd import aggregations
from pyspark_aws_projects.student_rdd.aggregations import (
    PASS_MARK,
    add,
    course_and_marks,
    course_and_one,
    gender_and_age,
    gender_and_marks,
    is_passed,
    mean_of,
    merge_ranges,
    merge_sum_count,
    to_range,
    to_sum_count,
)
from tests.shared.factories.student import StudentFactory


@pytest.mark.parametrize(("marks", "expected"), [(49, False), (50, False), (51, True), (0, False), (100, True)])
def test_is_passed_is_strictly_above_pass_mark(marks: int, expected: bool) -> None:
    assert PASS_MARK == 50
    assert is_passed(StudentFactory.build(marks=marks)) is expected


def test_gender_and_marks() -> None:
    student = StudentFactory.build(gender="Male", marks=77)

    assert gender_and_marks(student) == (student.gender, student.marks)


def test_gender_and_age() -> None:
    student = StudentFactory.build(gender="Male", age=31)

    assert gender_and_age(student) == (student.gender, student.age)


def test_course_and_marks() -> None:
    student = StudentFactory.build(course="OOP", marks=64)

    assert course_and_marks(student) == (student.course, student.marks)


def test_course_and_one() -> None:
    student = StudentFactory.build(course="PF")

    assert course_and_one(student) == (student.course, 1)


@pytest.mark.parametrize(("left", "right", "expected"), [(1, 2, 3), (0, 0, 0), (-1, 1, 0)])
def test_add(left: int, right: int, expected: int) -> None:
    assert add(left, right) == expected


def test_to_sum_count() -> None:
    assert to_sum_count(7) == (7, 1)


def test_merge_sum_count_adds_both_parts() -> None:
    assert merge_sum_count((10, 2), (5, 1)) == (15, 3)


def test_mean_of() -> None:
    assert mean_of((7, 2)) == 3.5
    assert mean_of((9, 1)) == 9.0


def test_to_range() -> None:
    assert to_range(42) == (42, 42)


@pytest.mark.parametrize(
    ("left", "right", "expected"),
    [
        ((20, 70), (10, 60), (10, 70)),  # min from right, max from left
        ((10, 60), (20, 70), (10, 70)),  # min from left, max from right
        ((10, 90), (20, 70), (10, 90)),  # both from left
        ((20, 70), (10, 90), (10, 90)),  # both from right
        ((5, 5), (5, 5), (5, 5)),
    ],
)
def test_merge_ranges(left: tuple[int, int], right: tuple[int, int], expected: tuple[int, int]) -> None:
    assert merge_ranges(left, right) == expected


def test_module_does_not_import_pyspark() -> None:
    tree = ast.parse(inspect.getsource(aggregations))
    imported = {
        alias.name.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names
    } | {node.module.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module}

    assert "pyspark" not in imported
