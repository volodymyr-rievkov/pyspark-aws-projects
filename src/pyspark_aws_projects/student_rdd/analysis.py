from typing import TYPE_CHECKING

from pyspark_aws_projects.student_rdd.aggregations import (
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
from pyspark_aws_projects.student_rdd.models import MarkRange, Student, StudentReport
from pyspark_aws_projects.student_rdd.parsing import is_data_line, parse_line

if TYPE_CHECKING:
    from pyspark import RDD, SparkContext


def _sum_by_key(pairs: "RDD[tuple[str, int]]") -> dict[str, int]:
    return pairs.reduceByKey(add).collectAsMap()


def _average_by_key(pairs: "RDD[tuple[str, int]]") -> dict[str, float]:
    return pairs.mapValues(to_sum_count).reduceByKey(merge_sum_count).mapValues(mean_of).collectAsMap()


def load_students(sc: "SparkContext", path: str) -> "RDD[Student]":
    """Read the CSV at path into Students, skipping the header and blank lines."""
    return sc.textFile(path).filter(is_data_line).map(parse_line)


def count_students(students: "RDD[Student]") -> int:
    return students.count()


def total_marks_by_gender(students: "RDD[Student]") -> dict[str, int]:
    return _sum_by_key(students.map(gender_and_marks))


def count_passed_failed(students: "RDD[Student]") -> tuple[int, int]:
    """Return (passed, failed)."""
    passed = students.filter(is_passed).count()
    return passed, students.count() - passed


def count_students_per_course(students: "RDD[Student]") -> dict[str, int]:
    return _sum_by_key(students.map(course_and_one))


def total_marks_per_course(students: "RDD[Student]") -> dict[str, int]:
    return _sum_by_key(students.map(course_and_marks))


def average_marks_per_course(students: "RDD[Student]") -> dict[str, float]:
    return _average_by_key(students.map(course_and_marks))


def marks_range_per_course(students: "RDD[Student]") -> dict[str, MarkRange]:
    return students.map(course_and_marks).mapValues(to_range).reduceByKey(merge_ranges).collectAsMap()


def average_age_by_gender(students: "RDD[Student]") -> dict[str, float]:
    return _average_by_key(students.map(gender_and_age))


def build_report(students: "RDD[Student]") -> StudentReport:
    """Run all eight metrics, caching the RDD because they reuse it."""
    students.cache()
    passed, failed = count_passed_failed(students)
    return StudentReport(
        total_students=count_students(students),
        total_marks_by_gender=total_marks_by_gender(students),
        passed=passed,
        failed=failed,
        students_per_course=count_students_per_course(students),
        total_marks_per_course=total_marks_per_course(students),
        average_marks_per_course=average_marks_per_course(students),
        marks_range_per_course=marks_range_per_course(students),
        average_age_by_gender=average_age_by_gender(students),
    )
