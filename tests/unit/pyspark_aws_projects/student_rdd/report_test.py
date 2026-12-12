from dataclasses import replace

import pytest

from pyspark_aws_projects.student_rdd.models import StudentReport
from pyspark_aws_projects.student_rdd.report import format_report


@pytest.fixture
def populated_report() -> StudentReport:
    return StudentReport(
        total_students=5,
        total_marks_by_gender={"Female": 191, "Male": 120},
        passed=3,
        failed=2,
        students_per_course={"DB": 3, "OOP": 2},
        total_marks_per_course={"DB": 220, "OOP": 91},
        average_marks_per_course={"DB": 220 / 3, "OOP": 45.5},
        marks_range_per_course={"DB": (50, 90), "OOP": (40, 51)},
        average_age_by_gender={"Female": 68 / 3, "Male": 29.0},
    )


def test_format_report_prints_eight_exact_lines(populated_report: StudentReport) -> None:
    assert format_report(populated_report) == (
        "Students: 5\n"
        "Total marks by gender: Female=191, Male=120\n"
        "Passed: 3, Failed: 2\n"
        "Students per course: DB=3, OOP=2\n"
        "Total marks per course: DB=220, OOP=91\n"
        "Average marks per course: DB=73.33, OOP=45.50\n"
        "Min/max marks per course: DB=50/90, OOP=40/51\n"
        "Average age by gender: Female=22.67, Male=29.00\n"
    )


def test_format_report_prints_none_for_empty_mappings() -> None:
    empty = StudentReport(
        total_students=0,
        total_marks_by_gender={},
        passed=0,
        failed=0,
        students_per_course={},
        total_marks_per_course={},
        average_marks_per_course={},
        marks_range_per_course={},
        average_age_by_gender={},
    )

    assert format_report(empty) == (
        "Students: 0\n"
        "Total marks by gender: (none)\n"
        "Passed: 0, Failed: 0\n"
        "Students per course: (none)\n"
        "Total marks per course: (none)\n"
        "Average marks per course: (none)\n"
        "Min/max marks per course: (none)\n"
        "Average age by gender: (none)\n"
    )


def test_format_report_rounds_averages_to_two_decimals(populated_report: StudentReport) -> None:
    report = replace(populated_report, average_marks_per_course={"Cloud": 11443 / 192, "DB": 59.0446, "PF": 59.004})

    line = format_report(report).splitlines()[5]

    assert line == "Average marks per course: Cloud=59.60, DB=59.04, PF=59.00"


def test_format_report_sorts_keys_inserted_unsorted(populated_report: StudentReport) -> None:
    unsorted = StudentReport(
        total_students=3,
        total_marks_by_gender={"Male": 1, "Female": 2},
        passed=1,
        failed=2,
        students_per_course={"PF": 1, "DB": 1, "Cloud": 1},
        total_marks_per_course={"PF": 1, "DB": 1, "Cloud": 1},
        average_marks_per_course={"PF": 1.0, "DB": 1.0, "Cloud": 1.0},
        marks_range_per_course={"PF": (1, 2), "DB": (1, 2), "Cloud": (1, 2)},
        average_age_by_gender={"Male": 1.0, "Female": 2.0},
    )

    lines = format_report(unsorted).splitlines()

    assert lines[1] == "Total marks by gender: Female=2, Male=1"
    assert lines[3] == "Students per course: Cloud=1, DB=1, PF=1"
    assert lines[7] == "Average age by gender: Female=2.00, Male=1.00"
