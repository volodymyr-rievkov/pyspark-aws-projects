from dataclasses import replace
from typing import Any

from pyspark_aws_projects.cdc.models import INSERT, Change, OpCounts, Person, RunSummary
from pyspark_aws_projects.cdc.settings import DEFAULT_FINAL_BUCKET, DEFAULT_TEMP_BUCKET, CdcSettings

_PERSON = Person(id=7, full_name="Rosa Huff", city="Phoenix")
_CHANGE = Change(op=INSERT, person=_PERSON)
_SETTINGS = CdcSettings(temp_bucket=DEFAULT_TEMP_BUCKET, final_bucket=DEFAULT_FINAL_BUCKET)
# The change-file run of specs/cdc/SPEC.md §7.3 (CDC_SAMPLE_RUN).
_RUN = RunSummary(
    source="s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv",
    snapshot="s3://cdc-final/snapshots/0002-20260101-000000000/",
    rows=6,
    changes=OpCounts(inserts=3, updates=2, deletes=1),
    previous_rows=4,
)


class PersonFactory:
    @staticmethod
    def build(**overrides: Any) -> Person:
        return replace(_PERSON, **overrides)


class ChangeFactory:
    @staticmethod
    def build(**overrides: Any) -> Change:
        return replace(_CHANGE, **overrides)


class CdcSettingsFactory:
    @staticmethod
    def build(**overrides: Any) -> CdcSettings:
        return replace(_SETTINGS, **overrides)


class RunSummaryFactory:
    @staticmethod
    def build(**overrides: Any) -> RunSummary:
        return replace(_RUN, **overrides)


class S3EventFactory:
    """An S3 notification event with one record per key; keys are given as they appear in the event."""

    @staticmethod
    def build(
        keys: tuple[str, ...] = ("ahmad_schema/Persons/LOAD00000001.csv",), bucket: str = DEFAULT_TEMP_BUCKET
    ) -> dict[str, Any]:
        return {"Records": [{"s3": {"bucket": {"name": bucket}, "object": {"key": key}}} for key in keys]}
