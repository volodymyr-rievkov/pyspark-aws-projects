"""Helpers for asserting on the stdout of CLI subprocess tests."""

import re

TASKKILL_NOISE = re.compile(r"^SUCCESS: .*\n", re.MULTILINE)  # Windows: PySpark's shutdown prints it to stdout


def clean_stdout(stdout: str) -> str:
    return TASKKILL_NOISE.sub("", stdout)
