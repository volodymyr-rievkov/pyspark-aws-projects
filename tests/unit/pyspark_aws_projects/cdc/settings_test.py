import pytest

from pyspark_aws_projects.cdc.lambda_function import DEFAULT_JOB_NAME, JOB_NAME_ENV
from pyspark_aws_projects.cdc.settings import (
    DEFAULT_FINAL_BUCKET,
    DEFAULT_TEMP_BUCKET,
    FINAL_BUCKET_ENV,
    TEMP_BUCKET_ENV,
    load_settings,
)
from tests.shared.constants import MOTO_ENV
from tests.shared.env_example import read_env_example
from tests.shared.factories.cdc import CdcSettingsFactory


def test_defaults_when_nothing_is_set() -> None:
    assert load_settings({}) == CdcSettingsFactory.build()


@pytest.mark.parametrize(("name", "field"), [(TEMP_BUCKET_ENV, "temp_bucket"), (FINAL_BUCKET_ENV, "final_bucket")])
def test_set_values_are_used(name: str, field: str) -> None:
    assert load_settings({name: "custom"}) == CdcSettingsFactory.build(**{field: "custom"})


@pytest.mark.parametrize("name", [TEMP_BUCKET_ENV, FINAL_BUCKET_ENV])
def test_empty_values_fall_back_to_defaults(name: str) -> None:
    assert load_settings({name: ""}) == CdcSettingsFactory.build()


def test_env_example_cdc_entries_match_the_settings() -> None:
    values = {name: value for name, value in read_env_example().items() if name.startswith("CDC_")}

    assert values == {
        TEMP_BUCKET_ENV: DEFAULT_TEMP_BUCKET,
        FINAL_BUCKET_ENV: DEFAULT_FINAL_BUCKET,
        JOB_NAME_ENV: DEFAULT_JOB_NAME,
    }


def test_env_example_aws_entries_match_the_moto_env() -> None:
    values = {name: value for name, value in read_env_example().items() if name.startswith("AWS_")}

    assert values == MOTO_ENV
