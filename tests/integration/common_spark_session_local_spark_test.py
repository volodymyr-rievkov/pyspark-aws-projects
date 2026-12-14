import sys

from pyspark import cloudpickle
from pyspark.sql import SparkSession

# Workers can't import this test module, so ship its functions by value.
cloudpickle.register_pickle_by_value(  # type: ignore[no-untyped-call]
    sys.modules[__name__]
)


def add_one(value: int) -> int:
    return value + 1


def test_local_spark_runs_a_job_on_python_workers(spark: SparkSession) -> None:
    result = spark.sparkContext.parallelize([1, 2, 3]).map(add_one).collect()

    assert result == [2, 3, 4]
