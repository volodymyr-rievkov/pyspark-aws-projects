import argparse


def positive_int(value: str) -> int:
    """Parse an integer of at least 1 for argparse."""
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be a positive integer: {value}")  # noqa: TRY003
    return number
