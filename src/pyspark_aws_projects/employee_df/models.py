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


@dataclass(frozen=True, slots=True)
class EmployeeReport:
    total_employees: int
    departments: list[str]
    employees_per_department: dict[str, int]
    employees_per_state: dict[str, int]
    employees_per_state_and_department: dict[tuple[str, str], int]
    salary_ranges: list[SalaryRange]
    average_bonus: float | None
    bonus_above_average: list[Employee]
    raised_employees: int
    total_salary: int
    total_salary_after_raise: int
