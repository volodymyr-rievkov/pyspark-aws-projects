import os
import sys
from collections.abc import Mapping, MutableMapping
from pathlib import Path

from pyspark.sql import SparkSession

DEFAULT_MASTER = "local[*]"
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
    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in {**QUIET_CONFIG, **(config or {})}.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(LOG_LEVEL)
    return session
