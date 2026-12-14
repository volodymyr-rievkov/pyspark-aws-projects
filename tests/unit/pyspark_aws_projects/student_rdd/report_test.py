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


@pytest.fixture
def empty_report() -> StudentReport:
    return StudentReport(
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


def test_format_report_prints_summary_and_aligned_tables(populated_report: StudentReport) -> None:
    assert format_report(populated_report) == (
        "Students: 5\n"
        "Passed: 3, Failed: 2\n"
        "\n"
        "By gender\n"
        "Gender  Total marks  Avg age\n"
        "Female          191    22.67\n"
        "Male            120    29.00\n"
        "\n"
        "By course\n"
        "Course  Students  Total marks  Avg marks  Min/max\n"
        "DB             3          220      73.33    50/90\n"
        "OOP            2           91      45.50    40/51\n"
    )


def test_format_report_prints_none_for_empty_tables(empty_report: StudentReport) -> None:
    assert format_report(empty_report) == (
        "Students: 0\nPassed: 0, Failed: 0\n\nBy gender\n(none)\n\nBy course\n(none)\n"
    )


def test_format_report_has_no_trailing_whitespace(populated_report: StudentReport) -> None:
    lines = format_report(populated_report).splitlines()

    assert all(line == line.rstrip() for line in lines)


def test_format_report_rounds_averages_to_two_decimals(populated_report: StudentReport) -> None:
    report = replace(
        populated_report,
        students_per_course={"Cloud": 1, "DB": 1, "PF": 1},
        total_marks_per_course={"Cloud": 1, "DB": 1, "PF": 1},
        marks_range_per_course={"Cloud": (1, 2), "DB": (1, 2), "PF": (1, 2)},
        average_marks_per_course={"Cloud": 11443 / 192, "DB": 59.0446, "PF": 59.004},
    )

    rows = format_report(report).splitlines()[-3:]

    assert [row.split()[3] for row in rows] == ["59.60", "59.04", "59.00"]


def test_format_report_sorts_keys_inserted_unsorted(populated_report: StudentReport) -> None:
    report = replace(
        populated_report,
        total_marks_by_gender={"Male": 1, "Female": 2},
        average_age_by_gender={"Male": 1.0, "Female": 2.0},
        students_per_course={"PF": 1, "DB": 1, "Cloud": 1},
        total_marks_per_course={"PF": 1, "DB": 1, "Cloud": 1},
        average_marks_per_course={"PF": 1.0, "DB": 1.0, "Cloud": 1.0},
        marks_range_per_course={"PF": (1, 2), "DB": (1, 2), "Cloud": (1, 2)},
    )

    lines = format_report(report).splitlines()

    assert [line.split()[0] for line in lines[5:7]] == ["Female", "Male"]
    assert [line.split()[0] for line in lines[-3:]] == ["Cloud", "DB", "PF"]


def test_format_report_marks_a_cell_missing_when_a_metric_lacks_the_key(populated_report: StudentReport) -> None:
    report = replace(populated_report, average_age_by_gender={"Female": 30.0})

    lines = format_report(report).splitlines()

    assert lines[5].split() == ["Female", "191", "30.00"]
    assert lines[6].split() == ["Male", "120", "-"]


def test_format_report_widens_columns_to_the_longest_cell(populated_report: StudentReport) -> None:
    report = replace(populated_report, total_marks_by_gender={"Female": 1234567890123, "Male": 1})

    lines = format_report(report).splitlines()

    assert len({len(line) for line in lines[4:7]}) == 1
