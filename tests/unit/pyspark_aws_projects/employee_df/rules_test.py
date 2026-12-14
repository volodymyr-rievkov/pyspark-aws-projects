import pytest

from pyspark_aws_projects.employee_df.rules import RAISE_AMOUNT, SENIOR_AGE, raised_salary
from tests.shared.factories.employee import EmployeeFactory


@pytest.mark.parametrize(
    ("age_offset", "raised"),
    [(-1, False), (0, False), (1, True)],
    ids=["below", "exactly-senior-age", "above"],
)
def test_raised_salary_is_strict_on_age(age_offset: int, raised: bool) -> None:
    employee = EmployeeFactory.build(age=SENIOR_AGE + age_offset)

    expected = employee.salary + RAISE_AMOUNT if raised else employee.salary
    assert raised_salary(employee.age, employee.salary) == expected


def test_raised_salary_keeps_salary_when_age_is_none() -> None:
    employee = EmployeeFactory.build()

    assert raised_salary(None, employee.salary) == employee.salary


def test_raised_salary_is_none_when_salary_is_none() -> None:
    assert raised_salary(EmployeeFactory.build(age=SENIOR_AGE + 1).age, None) is None
