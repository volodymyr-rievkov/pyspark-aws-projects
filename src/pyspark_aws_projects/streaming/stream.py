MEMORY_TABLE = "word_counts"  # memory sink query name, dropped after each once run
OUTPUT_MODE = "complete"
WATCH_TRIGGER = "1 second"
SPARK_CONFIG = {"spark.sql.shuffle.partitions": "1"}
