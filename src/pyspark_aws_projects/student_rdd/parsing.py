from pyspark_aws_projects.student_rdd.models import Student

HEADER = "age,gender,name,course,roll,marks,email"
FIELD_COUNT = 7


class MalformedRowError(ValueError):
    def __init__(self, reason: str, line: str) -> None:
        super().__init__(f"{reason}: {line!r}")


def is_data_line(line: str) -> bool:
    """Tell data rows apart from blank lines and the header."""
    stripped = line.strip()
    return bool(stripped) and stripped != HEADER


def _parse_int(field: str, raw: str, line: str) -> int:
    try:
        return int(raw)
    except ValueError as err:
        reason = f"invalid integer in field '{field}'"
        raise MalformedRowError(reason, line) from err


def parse_line(line: str) -> Student:
    """Parse one CSV data line into a Student, or raise MalformedRowError."""
    fields = line.strip().split(",")
    if len(fields) != FIELD_COUNT:
        reason = f"expected {FIELD_COUNT} fields, got {len(fields)}"
        raise MalformedRowError(reason, line)
    age, gender, name, course, roll, marks, email = fields
    return Student(
        age=_parse_int("age", age, line),
        gender=gender,
        name=name,
        course=course,
        roll=roll,
        marks=_parse_int("marks", marks, line),
        email=email,
    )
