from typing import TYPE_CHECKING

from pyspark.sql import functions as sf

from pyspark_aws_projects.common.words import COUNT, WORD
from pyspark_aws_projects.etl_postgres.models import WordSummary
from pyspark_aws_projects.etl_postgres.settings import PostgresSettings
from pyspark_aws_projects.etl_postgres.summary import DISTINCT, TOTAL, to_summary

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

JDBC_DRIVER = "org.postgresql.Driver"
JDBC_PACKAGE = "org.postgresql:postgresql:42.7.15"
SPARK_CONFIG = {"spark.jars.packages": JDBC_PACKAGE}
SAVE_MODES = ("overwrite", "append")
DEFAULT_TOP = 10


def read_lines(spark: "SparkSession", path: str) -> "DataFrame":
    """Read a text file, one row per line."""
    return spark.read.text(path)


def summarize(lines: "DataFrame", counts: "DataFrame", top: int) -> WordSummary:
    """Count lines and words and pick the top words; runs three small Spark jobs."""
    totals = counts.agg(sf.sum(COUNT).alias(TOTAL), sf.count(sf.lit(1)).alias(DISTINCT)).collect()[0]
    top_rows = counts.orderBy(sf.col(COUNT).desc(), sf.col(WORD).asc()).limit(top).collect()
    return to_summary(lines.count(), totals, top_rows)


def save_counts(counts: "DataFrame", settings: PostgresSettings, mode: str) -> None:
    """Write the counts to the settings' table over JDBC; see the spec for the save modes."""
    (
        counts.write.format("jdbc")
        .option("driver", JDBC_DRIVER)
        .option("url", settings.url)
        .option("dbtable", settings.table)
        .option("user", settings.user)
        .option("password", settings.password)
        .option("truncate", "true")
        .mode(mode)
        .save()
    )
