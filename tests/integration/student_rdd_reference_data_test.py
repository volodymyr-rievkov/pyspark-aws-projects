from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pyspark_aws_projects.student_rdd.analysis import build_report, load_students
from tests.shared.constants import STUDENT_REFERENCE_REPORT

DATA_FILE = Path(__file__).resolve().parents[2] / "data" / "StudentData.csv"

pytestmark = pytest.mark.skipif(not DATA_FILE.is_file(), reason="data/StudentData.csv is not present")


def test_report_matches_reference_answers(spark: SparkSession) -> None:
    report = build_report(load_students(spark.sparkContext, str(DATA_FILE)))
    expected = STUDENT_REFERENCE_REPORT

    assert report.total_students == expected.total_students
    assert report.total_marks_by_gender == expected.total_marks_by_gender
    assert (report.passed, report.failed) == (expected.passed, expected.failed)
    assert report.students_per_course == expected.students_per_course
    assert report.total_marks_per_course == expected.total_marks_per_course
    assert report.average_marks_per_course == pytest.approx(expected.average_marks_per_course, abs=0.005)
    assert report.marks_range_per_course == expected.marks_range_per_course
    assert report.average_age_by_gender == pytest.approx(expected.average_age_by_gender, abs=0.005)
