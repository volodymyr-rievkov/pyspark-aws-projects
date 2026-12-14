from pyspark_aws_projects.student_rdd.models import StudentReport
from pyspark_aws_projects.student_rdd.report import format_report
from tests.shared.constants import STUDENT_REFERENCE_REPORT

# Example from specs/student-rdd/SPEC.md section 5.6.
EXPECTED = """\
Students: 1000
Passed: 630, Failed: 370

By gender
Gender  Total marks  Avg age
Female        29636    28.49
Male          30461    28.52

By course
Course  Students  Total marks  Avg marks  Min/max
Cloud        192        11443      59.60    20/99
DB           157         9270      59.04    20/98
DSA          176        10950      62.22    20/99
MVC          157         9585      61.05    22/99
OOP          152         8916      58.66    20/99
PF           166         9933      59.84    20/99
"""


def test_student_report_renders_through_shared_table() -> None:
    assert format_report(STUDENT_REFERENCE_REPORT) == EXPECTED


def test_empty_student_report_renders_placeholder_tables() -> None:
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

    assert format_report(empty) == ("Students: 0\nPassed: 0, Failed: 0\n\nBy gender\n(none)\n\nBy course\n(none)\n")
