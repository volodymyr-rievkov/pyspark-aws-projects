from collections.abc import Mapping

from pyspark_aws_projects.common.table import EMPTY, format_table
from pyspark_aws_projects.employee_df.models import EmployeeReport
from pyspark_aws_projects.employee_df.rules import BONUS_DEPARTMENT, BONUS_STATE, RAISE_AMOUNT, SENIOR_AGE


def _summary_lines(report: EmployeeReport) -> list[str]:
    names = ", ".join(report.departments) or EMPTY
    return [f"Employees: {report.total_employees}", f"Departments ({len(report.departments)}): {names}"]


def _count_table(title: str, key_header: str, counts: Mapping[str, int]) -> list[str]:
    rows = [[key, str(counts[key])] for key in sorted(counts)]
    return [title, *format_table([key_header, "Employees"], rows)]


def _matrix_lines(report: EmployeeReport) -> list[str]:
    counts = report.employees_per_state_and_department
    states = sorted({state for state, _ in counts})
    departments = sorted({department for _, department in counts})
    rows = [[state, *(str(counts.get((state, department), 0)) for department in departments)] for state in states]
    return ["Employees by state and department", *format_table(["State", *departments], rows)]


def _salary_range_lines(report: EmployeeReport) -> list[str]:
    rows = [[r.department, str(r.min_salary), str(r.max_salary)] for r in report.salary_ranges]
    table = format_table(["Department", "Min salary", "Max salary"], rows)
    return ["Salary range by department (ascending by max, then min)", *table]


def _bonus_lines(report: EmployeeReport) -> list[str]:
    average = "-" if report.average_bonus is None else f"{report.average_bonus:.2f}"
    rows = [[str(e.employee_id), e.employee_name, str(e.bonus)] for e in report.bonus_above_average]
    return [
        f"Average bonus in {BONUS_STATE}: {average}",
        f"{BONUS_DEPARTMENT} employees in {BONUS_STATE} with a bonus above it: {len(report.bonus_above_average)}",
        *format_table(["ID", "Name", "Bonus"], rows, left_aligned=2),
    ]


def _raise_lines(report: EmployeeReport) -> list[str]:
    return [
        f"Salary raise (+{RAISE_AMOUNT} when age > {SENIOR_AGE}): {report.raised_employees} employees",
        f"Total salary: {report.total_salary} -> {report.total_salary_after_raise}",
    ]


def format_report(report: EmployeeReport) -> str:
    """Render the report as sections separated by a blank line, each line newline-terminated."""
    sections = [
        _summary_lines(report),
        _count_table("Employees by department", "Department", report.employees_per_department),
        _count_table("Employees by state", "State", report.employees_per_state),
        _matrix_lines(report),
        _salary_range_lines(report),
        _bonus_lines(report),
        _raise_lines(report),
    ]
    return "\n\n".join("\n".join(lines) for lines in sections) + "\n"
