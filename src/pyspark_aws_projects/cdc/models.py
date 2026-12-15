from dataclasses import dataclass

INSERT, UPDATE, DELETE = "I", "U", "D"


@dataclass(frozen=True, slots=True)
class Person:
    id: int
    full_name: str
    city: str


@dataclass(frozen=True, slots=True)
class Change:
    op: str  # INSERT | UPDATE | DELETE
    person: Person  # the new row (I, U) or the deleted row (D)


@dataclass(frozen=True, slots=True)
class OpCounts:
    inserts: int
    updates: int
    deletes: int


@dataclass(frozen=True, slots=True)
class RunSummary:
    source: str  # s3://bucket/key of the input
    snapshot: str  # s3://final/snapshots/NNNN-stem/
    rows: int  # rows in the new snapshot
    changes: OpCounts | None = None  # None for a full load
    previous_rows: int | None = None  # None for a full load
