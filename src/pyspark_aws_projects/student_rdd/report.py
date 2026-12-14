from collections.abc import Callable, Mapping, Sequence

from pyspark_aws_projects.student_rdd.models import StudentReport

EMPTY = "(none)"
MISSING = "-"
GAP = "  "


def _cell[T](values: Mapping[str, T], key: str, render: Callable[[T], str]) -> str:
    """Render values[key], or a placeholder when this metric has no entry for the key."""
    return render(values[key]) if key in values else MISSING


def _table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    """Lay out rows under headers: first column left-aligned, the rest right-aligned."""
    if not rows:
        return [EMPTY]
    widths = [max(len(cell) for cell in column) for column in zip(headers, *rows, strict=True)]
    lines = [headers, *rows]
    return [GAP.join(_align(i, cell, widths[i]) for i, cell in enumerate(line)) for line in lines]


def _align(index: int, cell: str, width: int) -> str:
    return cell.ljust(width) if index == 0 else cell.rjust(width)


def _gender_rows(report: StudentReport) -> list[list[str]]:
    marks, ages = report.total_marks_by_gender, report.average_age_by_gender
    return [
        [key, _cell(marks, key, str), _cell(ages, key, _two_decimals)] for key in sorted(marks.keys() | ages.keys())
    ]


def _course_rows(report: StudentReport) -> list[list[str]]:
    metrics = (
        report.students_per_course,
        report.total_marks_per_course,
        report.average_marks_per_course,
        report.marks_range_per_course,
    )
    return [
        [
            key,
            _cell(report.students_per_course, key, str),
            _cell(report.total_marks_per_course, key, str),
            _cell(report.average_marks_per_course, key, _two_decimals),
            _cell(report.marks_range_per_course, key, _range),
        ]
        for key in sorted(set().union(*metrics))
    ]


def _two_decimals(value: float) -> str:
    return f"{value:.2f}"


def _range(bounds: tuple[int, int]) -> str:
    low, high = bounds
    return f"{low}/{high}"


def format_report(report: StudentReport) -> str:
    """Render the summary plus per-gender and per-course tables, one newline-terminated line each."""
    gender = _table(["Gender", "Total marks", "Avg age"], _gender_rows(report))
    course = _table(["Course", "Students", "Total marks", "Avg marks", "Min/max"], _course_rows(report))
    lines = [
        f"Students: {report.total_students}",
        f"Passed: {report.passed}, Failed: {report.failed}",
        "",
        "By gender",
        *gender,
        "",
        "By course",
        *course,
    ]
    return "".join(f"{line}\n" for line in lines)
