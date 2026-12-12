from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.student_rdd.analysis import build_report, load_students
from pyspark_aws_projects.student_rdd.models import StudentReport
from pyspark_aws_projects.student_rdd.parsing import HEADER
from tests.shared.factories.student import StudentFactory

CSV_LINES = [
    StudentFactory.build_line(gender="Female", course="DB", age=20, marks=50),
    StudentFactory.build_line(gender="Female", course="OOP", age=22, marks=51),
    StudentFactory.build_line(gender="Male", course="DB", age=30, marks=80),
    StudentFactory.build_line(gender="Male", course="OOP", age=28, marks=40),
    StudentFactory.build_line(gender="Female", course="DB", age=26, marks=90),
]


def _report_for(spark: SparkSession, path: Path) -> StudentReport:
    return build_report(load_students(spark.sparkContext, str(path)))


def test_build_report_matches_hand_computed_values(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "students.csv"
    csv.write_text("\n".join([HEADER, *CSV_LINES]) + "\n", encoding="utf-8")

    report = _report_for(spark, csv)

    assert report.total_students == 5
    assert report.total_marks_by_gender == {"Female": 191, "Male": 120}
    assert (report.passed, report.failed) == (3, 2)
    assert report.students_per_course == {"DB": 3, "OOP": 2}
    assert report.total_marks_per_course == {"DB": 220, "OOP": 91}
    assert report.average_marks_per_course == {"DB": pytest.approx(220 / 3), "OOP": pytest.approx(45.5)}
    assert report.marks_range_per_course == {"DB": (50, 90), "OOP": (40, 51)}
    assert report.average_age_by_gender == {"Female": pytest.approx(68 / 3), "Male": pytest.approx(29.0)}


def test_build_report_parses_file_with_blank_lines_and_crlf(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "crlf.csv"
    text = "\r\n".join([HEADER, "", CSV_LINES[0], "   ", CSV_LINES[2], ""]) + "\r\n"
    csv.write_bytes(text.encode("utf-8"))

    report = _report_for(spark, csv)

    assert report.total_students == 2
    assert report.total_marks_by_gender == {"Female": 50, "Male": 80}


def test_build_report_of_header_only_file_is_empty(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "header_only.csv"
    csv.write_text(HEADER + "\n", encoding="utf-8")

    assert _report_for(spark, csv) == StudentReport(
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


def test_build_report_fails_on_malformed_row(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "malformed.csv"
    csv.write_text("\n".join([HEADER, CSV_LINES[0], "1,Female,Only Four"]) + "\n", encoding="utf-8")

    with pytest.raises(Exception, match="expected 7 fields"):
        _report_for(spark, csv)


def test_build_report_fails_on_non_integer_marks(spark: SparkSession, tmp_path: Path) -> None:
    csv = tmp_path / "bad_marks.csv"
    csv.write_text("\n".join([HEADER, StudentFactory.build_line(marks="abc")]) + "\n", encoding="utf-8")

    with pytest.raises(Exception, match="invalid integer in field 'marks'"):
        _report_for(spark, csv)
