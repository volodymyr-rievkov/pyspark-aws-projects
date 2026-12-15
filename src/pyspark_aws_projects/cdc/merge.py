from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as sf
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pyspark_aws_projects.cdc.models import DELETE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row, SparkSession

ID, FULL_NAME, CITY, OP = "id", "full_name", "city", "op"
SEQ, RANK = "seq", "rank"  # helper columns of apply_changes
COUNT = "count"
PERSON_COLUMNS = (ID, FULL_NAME, CITY)
PERSON_SCHEMA = StructType(
    [StructField(ID, IntegerType()), StructField(FULL_NAME, StringType()), StructField(CITY, StringType())]
)
CHANGE_SCHEMA = StructType([StructField(OP, StringType()), *PERSON_SCHEMA.fields])


def read_source(spark: "SparkSession", path: str, schema: StructType) -> "DataFrame":
    """Read headerless CSV rows with an explicit schema; malformed lines fail."""
    return spark.read.schema(schema).option("mode", "FAILFAST").csv(path)


def read_snapshot(spark: "SparkSession", path: str) -> "DataFrame":
    """Read a snapshot folder: CSV with a header, typed person columns."""
    return spark.read.schema(PERSON_SCHEMA).option("mode", "FAILFAST").option("header", True).csv(path)  # noqa: FBT003


def apply_changes(current: "DataFrame", changes: "DataFrame") -> "DataFrame":
    """Apply the newest change per id to the current rows (specs/cdc/SPEC.md section 3.3)."""
    latest = (
        changes.withColumn(SEQ, sf.monotonically_increasing_id())
        .withColumn(RANK, sf.row_number().over(Window.partitionBy(ID).orderBy(sf.col(SEQ).desc())))
        .filter(sf.col(RANK) == 1)
    )
    return current.join(latest, ID, "left_anti").unionByName(
        latest.filter(sf.col(OP) != DELETE).select(*PERSON_COLUMNS)
    )


def count_ops(changes: "DataFrame") -> "list[Row]":
    """Count the change rows per op; returns (op, count) rows."""
    return changes.groupBy(OP).count().collect()


def count_missing_ids(frame: "DataFrame") -> int:
    """Count the rows whose id is empty."""
    return frame.filter(sf.col(ID).isNull()).count()


def write_snapshot(frame: "DataFrame", path: str) -> None:
    """Write the frame as one CSV part file sorted by id, with a header; the folder must not exist."""
    frame.repartition(1).sortWithinPartitions(ID).write.option("header", True).csv(path)  # noqa: FBT003
