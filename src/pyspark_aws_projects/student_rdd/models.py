from dataclasses import dataclass

type MarkRange = tuple[int, int]  # (min, max)


@dataclass(frozen=True, slots=True)
class Student:
    age: int
    gender: str
    name: str
    course: str
    roll: str
    marks: int
    email: str


@dataclass(frozen=True, slots=True)
class StudentReport:
    total_students: int
    total_marks_by_gender: dict[str, int]
    passed: int
    failed: int
    students_per_course: dict[str, int]
    total_marks_per_course: dict[str, int]
    average_marks_per_course: dict[str, float]
    marks_range_per_course: dict[str, MarkRange]
    average_age_by_gender: dict[str, float]
