import argparse

import pytest

from pyspark_aws_projects.common.cli import positive_int


def test_positive_int_parses_a_positive_integer() -> None:
    assert positive_int("3") == 3


def test_positive_int_accepts_the_lower_bound() -> None:
    assert positive_int("1") == 1


@pytest.mark.parametrize("value", ["0", "-2"])
def test_positive_int_rejects_less_than_one(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="must be a positive integer"):
        positive_int(value)


def test_positive_int_rejects_a_non_number() -> None:
    with pytest.raises(ValueError, match="invalid literal"):
        positive_int("x")
