from collections.abc import Mapping
from dataclasses import dataclass

TEMP_BUCKET_ENV = "CDC_TEMP_BUCKET"
FINAL_BUCKET_ENV = "CDC_FINAL_BUCKET"
DEFAULT_TEMP_BUCKET = "cdc-temp"
DEFAULT_FINAL_BUCKET = "cdc-final"


@dataclass(frozen=True, slots=True)
class CdcSettings:
    temp_bucket: str
    final_bucket: str


def load_settings(environ: Mapping[str, str]) -> CdcSettings:
    """Read the bucket names from `environ`; an unset or empty variable means the default."""
    return CdcSettings(
        temp_bucket=environ.get(TEMP_BUCKET_ENV) or DEFAULT_TEMP_BUCKET,
        final_bucket=environ.get(FINAL_BUCKET_ENV) or DEFAULT_FINAL_BUCKET,
    )
