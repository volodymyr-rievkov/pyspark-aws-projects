from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from time import sleep

from pyspark.errors import PySparkRuntimeError

PACKAGES_KEY = "spark.jars.packages"
GATEWAY_EXITED = "JAVA_GATEWAY_EXITED"
START_ATTEMPTS = 3
RETRY_DELAY_SECONDS = 5


def startup_config(test_files: Iterable[Path], configs: Mapping[str, Mapping[str, str]]) -> dict[str, str]:
    """Merge the start-up Spark config of each project that has a collected `<project>_*` test file."""
    names = [path.name for path in test_files]
    merged: dict[str, str] = {}
    for project, config in configs.items():
        if any(name.startswith(f"{project}_") for name in names):
            merged.update(config)
    return merged


def start_session[T](start: Callable[[Mapping[str, str]], T], config: Mapping[str, str]) -> T:
    """Call start(config); with packages in config, retry a failed JVM start (a download) up to START_ATTEMPTS."""
    attempts = START_ATTEMPTS if PACKAGES_KEY in config else 1
    for _ in range(attempts - 1):
        try:
            return start(config)
        except PySparkRuntimeError as error:
            if error.getCondition() != GATEWAY_EXITED:
                raise
            sleep(RETRY_DELAY_SECONDS)
    return start(config)
