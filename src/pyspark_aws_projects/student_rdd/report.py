from collections.abc import Mapping

from pyspark_aws_projects.student_rdd.models import StudentReport

EMPTY = "(none)"


def _join(values: Mapping[str, str]) -> str:
    """Join entries as sorted key=value pairs, or a placeholder when empty."""
    return ", ".join(f"{key}={values[key]}" for key in sorted(values)) or EMPTY


def format_report(report: StudentReport) -> str:
    """Render the report as eight text lines, each ending in a newline."""
    averages = {k: f"{v:.2f}" for k, v in report.average_marks_per_course.items()}
    ranges = {k: f"{lo}/{hi}" for k, (lo, hi) in report.marks_range_per_course.items()}
    ages = {k: f"{v:.2f}" for k, v in report.average_age_by_gender.items()}
    lines = [
        f"Students: {report.total_students}",
        f"Total marks by gender: {_join(_as_text(report.total_marks_by_gender))}",
        f"Passed: {report.passed}, Failed: {report.failed}",
        f"Students per course: {_join(_as_text(report.students_per_course))}",
        f"Total marks per course: {_join(_as_text(report.total_marks_per_course))}",
        f"Average marks per course: {_join(averages)}",
        f"Min/max marks per course: {_join(ranges)}",
        f"Average age by gender: {_join(ages)}",
    ]
    return "".join(f"{line}\n" for line in lines)


def _as_text(values: Mapping[str, int]) -> dict[str, str]:
    return {key: str(value) for key, value in values.items()}
