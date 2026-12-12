from pyspark_aws_projects.student_rdd.models import MarkRange, Student

PASS_MARK = 50


def is_passed(student: Student) -> bool:
    return student.marks > PASS_MARK


def gender_and_marks(student: Student) -> tuple[str, int]:
    return student.gender, student.marks


def gender_and_age(student: Student) -> tuple[str, int]:
    return student.gender, student.age


def course_and_marks(student: Student) -> tuple[str, int]:
    return student.course, student.marks


def course_and_one(student: Student) -> tuple[str, int]:
    return student.course, 1


def add(left: int, right: int) -> int:
    return left + right


def to_sum_count(value: int) -> tuple[int, int]:
    return value, 1


def merge_sum_count(left: tuple[int, int], right: tuple[int, int]) -> tuple[int, int]:
    return left[0] + right[0], left[1] + right[1]


def mean_of(sum_count: tuple[int, int]) -> float:
    """Average from a (sum, count) pair; count is at least 1 per key."""
    total, count = sum_count
    return total / count


def to_range(value: int) -> MarkRange:
    return value, value


def merge_ranges(left: MarkRange, right: MarkRange) -> MarkRange:
    return min(left[0], right[0]), max(left[1], right[1])
