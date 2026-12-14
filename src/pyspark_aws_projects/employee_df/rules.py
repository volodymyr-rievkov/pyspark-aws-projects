SENIOR_AGE = 45
RAISE_AMOUNT = 500
BONUS_STATE = "NY"
BONUS_DEPARTMENT = "Finance"


def raised_salary(age: int | None, salary: int | None) -> int | None:
    """Task-9 rule: add the raise when age > SENIOR_AGE; nulls pass through unchanged."""
    if age is None or salary is None:
        return salary
    return salary + RAISE_AMOUNT if age > SENIOR_AGE else salary
