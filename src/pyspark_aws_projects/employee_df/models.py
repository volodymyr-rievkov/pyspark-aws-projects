from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Employee:
    employee_id: int
    employee_name: str
    department: str
    state: str
    salary: int
    age: int
    bonus: int


@dataclass(frozen=True, slots=True)
class SalaryRange:
    department: str
    min_salary: int
    max_salary: int
