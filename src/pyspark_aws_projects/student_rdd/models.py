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
