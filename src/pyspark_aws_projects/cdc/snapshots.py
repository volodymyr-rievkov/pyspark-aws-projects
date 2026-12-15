from collections.abc import Sequence
from pathlib import PurePosixPath

SNAPSHOT_PREFIX = "snapshots/"
LOAD_PREFIX = "LOAD"


def is_full_load(key: str) -> bool:
    """A full load is recognised by the file name only."""
    return PurePosixPath(key).name.startswith(LOAD_PREFIX)


def latest_snapshot(prefixes: Sequence[str]) -> str | None:
    """The newest snapshot prefix (zero padding makes string order the run order)."""
    return max(prefixes, default=None)


def next_snapshot(prefixes: Sequence[str], source_key: str) -> str:
    """The prefix of the snapshot the next run writes for `source_key`."""
    latest = latest_snapshot(prefixes)
    number = int(latest.removeprefix(SNAPSHOT_PREFIX)[:4]) + 1 if latest else 1
    return f"{SNAPSHOT_PREFIX}{number:04d}-{PurePosixPath(source_key).stem}/"


def s3_uri(bucket: str, key: str) -> str:
    return f"s3://{bucket}/{key}"
