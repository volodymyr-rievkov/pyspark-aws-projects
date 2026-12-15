import os
import sys
from collections.abc import Mapping, MutableMapping
from pathlib import Path
from time import sleep

from pyspark.errors import PySparkRuntimeError
from pyspark.sql import SparkSession

DEFAULT_MASTER = "local[*]"
PACKAGES_KEY = "spark.jars.packages"
GATEWAY_EXITED = "JAVA_GATEWAY_EXITED"
START_ATTEMPTS = 3
RETRY_DELAY_SECONDS = 5
LOG_LEVEL = "ERROR"
LOG_CONFIG = Path(__file__).with_name("log4j2.properties")
QUIET_CONFIG = {
    "spark.ui.showConsoleProgress": "false",
    "spark.driver.extraJavaOptions": f"-Dlog4j2.configurationFile={LOG_CONFIG.as_uri()}",
}


def use_current_python(environ: MutableMapping[str, str]) -> None:
    """Point Spark's Python workers at the running interpreter."""
    environ["PYSPARK_PYTHON"] = sys.executable


def create_spark_session(
    app_name: str,
    master: str = DEFAULT_MASTER,
    config: Mapping[str, str] | None = None,
) -> SparkSession:
    """Create (or reuse) a quiet local SparkSession whose workers use this interpreter."""
    use_current_python(os.environ)
    settings = {**QUIET_CONFIG, **(config or {})}
    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in settings.items():
        builder = builder.config(key, value)
    session = _start(builder, START_ATTEMPTS if PACKAGES_KEY in settings else 1)
    session.sparkContext.setLogLevel(LOG_LEVEL)
    return session


def _start(builder: SparkSession.Builder, attempts: int) -> SparkSession:
    """Start the session, retrying a failed JVM start (e.g. a package download) up to `attempts` times."""
    for _ in range(attempts - 1):
        try:
            return builder.getOrCreate()
        except PySparkRuntimeError as error:
            if error.getCondition() != GATEWAY_EXITED:
                raise
            sleep(RETRY_DELAY_SECONDS)
    return builder.getOrCreate()
