# data/

Datasets live here but are **not in git** (too large; the pre-commit hook rejects files over 64 KB).
Sources: the course clone `course-master-big-data-with-pyspark-and-aws/Code/` (StudentData, OfficeDataProject,
WordData, Sample) and MovieLens-small (ratings, movies). A fetch script will go in `scripts/`.

For `student_rdd`: copy `StudentData.csv` from the course clone (`Code/02-Spark RDDs/StudentData.csv`) into `data/`.

For `employee_df`: copy `OfficeDataProject.csv` from `Code/03-Spark DFs/` into `data/`.

For `als_recommender`: copy `ratings.csv` and `movies.csv` from
`Code/04-Collaborative filtering/Data Set/Colaborative Filtering Dataset/` into `data/`.

For `streaming`: copy `WordData.txt` from `Code/05-Spark Streaming/` into `data/streaming/` (a folder, because
the CLI reads every file in it; `06-ETL/WordData.txt` is a different file).

For `etl_postgres`: copy `WordData.txt` from `Code/06-ETL/` into `data/etl_postgres/` (a different file from the
streaming one).

For `cdc`: copy `Dump` from `Code/07-Project (CDC)/` into `data/cdc/`.
