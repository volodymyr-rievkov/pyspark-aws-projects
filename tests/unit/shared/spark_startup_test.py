from pathlib import Path

import pytest

from tests.shared.spark_startup import startup_config

PACKAGES = {"spark.jars.packages": "g:a:1"}
TIMEZONE = {"spark.sql.session.timeZone": "UTC"}
CONFIGS = {"alpha": PACKAGES, "beta": TIMEZONE}


@pytest.mark.parametrize(
    ("names", "expected"),
    [
        pytest.param(["alpha_x_test.py"], PACKAGES, id="one-project"),
        pytest.param(["alpha_x_test.py", "alpha_y_test.py", "beta_x_test.py"], PACKAGES | TIMEZONE, id="two-projects"),
        pytest.param(["gamma_x_test.py"], {}, id="project-without-config"),
        pytest.param(["alphabet_x_test.py", "x_alpha_test.py"], {}, id="name-only-contains-project"),
        pytest.param([], {}, id="empty-run"),
    ],
)
def test_startup_config_merges_the_configs_of_collected_projects(names: list[str], expected: dict[str, str]) -> None:
    files = [Path("tests", "integration", name) for name in names]

    assert startup_config(files, CONFIGS) == expected
