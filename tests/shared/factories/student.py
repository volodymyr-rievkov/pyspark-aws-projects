from dataclasses import replace
from typing import Any

from pyspark_aws_projects.student_rdd.models import Student

_DEFAULT = Student(age=28, gender="Female", name="Ann Lee", course="DB", roll="02984", marks=59, email="ann@x.com")


class StudentFactory:
    @staticmethod
    def build(**overrides: Any) -> Student:
        return replace(_DEFAULT, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        s = StudentFactory.build(**overrides)
        return ",".join([str(s.age), s.gender, s.name, s.course, s.roll, str(s.marks), s.email])
