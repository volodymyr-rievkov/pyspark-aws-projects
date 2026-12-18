# pyspark-aws-projects

Hands-on PySpark and AWS projects (RDD, DataFrames, ALS, streaming, ETL, CDC), implemented test-first and tested locally with LocalStack.

## Projects at a glance

Six hands-on projects from the PySpark & AWS course, built test-first. Each lives in
`src/pyspark_aws_projects/<project>/` with its own README and demo script.

| # | Project | Topic | Tech |
|---|---|---|---|
| 1 | [`student_rdd`](src/pyspark_aws_projects/student_rdd) | Student data analysis | PySpark RDD |
| 2 | [`employee_df`](src/pyspark_aws_projects/employee_df) | Employee data analysis | PySpark DataFrame |
| 3 | [`als_recommender`](src/pyspark_aws_projects/als_recommender) | Movie recommender | Spark MLlib (ALS) |
| 4 | [`streaming`](src/pyspark_aws_projects/streaming) | Live word count | Structured Streaming |
| 5 | [`etl_postgres`](src/pyspark_aws_projects/etl_postgres) | Text → word count → database | Spark + JDBC + Postgres |
| 6 | [`cdc`](src/pyspark_aws_projects/cdc) | Change data capture into S3 | S3, Lambda, Glue, DMS (emulated) |

**1. student_rdd: Student data analysis.**
Analyzes 1,000 student records: pass/fail counts, marks by gender, and per-course stats.
*How:* The RDD API (map, filter, reduceByKey) parses the CSV and aggregates it. A pure function computes each result, and a thin Spark wrapper runs it.

**2. employee_df: Employee data analysis.**
Answers questions about employees: counts per department and state, salary min/max, and a bonus rule for NY Finance staff. It also saves the employees older than 45.
*How:* The DataFrame API with an explicit schema (groupBy, agg, when/otherwise, filter). Business rules are kept in a separate module, and results are written out as CSV.

**3. als_recommender: Movie recommender.**
Recommends 5 movies per user from 100k MovieLens ratings.
*How:* An 80/20 split, an ALS model, and a CrossValidator grid search over rank and regParam. The best model is scored by RMSE on the test set, and its recommendations are joined to movie titles.

**4. streaming: Live word count.**
Counts words in text files as they are dropped into a folder, and the counts update live.
*How:* Structured Streaming (`readStream.text`, `groupBy.count`, complete output mode). An optional checkpoint keeps the totals between runs.

**5. etl_postgres: Text → word count → database.**
A small ETL pipeline that reads a text file, counts the words, and loads the result into a Postgres table.
*How:* Extract with `spark.read.text`, transform with split, explode and groupBy, and load over JDBC. Postgres runs in Docker (instead of RDS). I also fixed a course bug: the `mode` option was passed incorrectly, so the second run failed.

**6. cdc: Full load + ongoing replication into S3 (capstone).**
Keeps a database table in sync in S3. A full load is followed by change files containing inserts, updates and deletes, and each run produces a new snapshot.
*How:* A DMS simulator uploads files to a temp bucket. An S3 event triggers a Lambda, which starts a Glue job. The job merges the changes into the latest snapshot with Spark and writes a new snapshot to a final bucket. AWS is emulated locally with moto in Docker.

## Setup
```
uv sync
uv run pre-commit install --hook-type pre-commit --hook-type commit-msg
```

Optional, for the tokensave code index (local dev tooling only; `.claude/settings.local.json` and `.mcp.json` are gitignored):
```
tokensave init
tokensave install --local --agent claude
uv run pre-commit install -c .tokensave-hooks.yaml --hook-type post-commit --hook-type post-merge --hook-type post-rewrite --hook-type post-checkout
```

## Presentation demos
Each project has a `demo.sh` that runs its crucial commands with readable output (Spark logs hidden, shown only if a
step fails). Run with bash from anywhere; data files must be in `data/` (see `data/README.md`). `etl_postgres` and
`cdc` start their Docker service themselves; `cdc` recreates moto, so its buckets start empty.
```
bash src/pyspark_aws_projects/student_rdd/demo.sh
bash src/pyspark_aws_projects/employee_df/demo.sh
bash src/pyspark_aws_projects/als_recommender/demo.sh   # about 2 minutes
bash src/pyspark_aws_projects/streaming/demo.sh
bash src/pyspark_aws_projects/etl_postgres/demo.sh
bash src/pyspark_aws_projects/cdc/demo.sh
```
Outputs go to `output/` (gitignored).

## Tests
```
docker compose -f docker-compose.test.yaml up -d --wait
uv run pytest -m unit
uv run pytest -m integration
```
Integration tests start a local Spark, so they need Java 17+. The `etl_postgres` ones also need Postgres from the
compose command above (they fail, never skip, without it), and the first run downloads the JDBC driver jar.
The `cdc` ones need the `moto` service of the same compose file (S3 and Glue API on port 5000; they fail,
never skip, without it); the `aws` dependency group (boto3) is installed by `uv sync`.
The `postgres` dependency group (psycopg) is installed by `uv sync`; `.env.example` lists the `ETL_POSTGRES_*`
settings for running the CLI. The reference-data tests skip when
`data/StudentData.csv`, `data/OfficeDataProject.csv` or the `als_recommender` files (`data/ratings.csv`,
`data/movies.csv`) or `data/streaming/WordData.txt` or `data/etl_postgres/WordData.txt` are missing. Writing files (`employee_df --output` and its
writer tests) on Windows needs winutils + `HADOOP_HOME`; those tests skip without it. The `streaming` integration
tests write checkpoint files, so on Windows they need `HADOOP_HOME` too.
`als_recommender` needs the `ml` group (numpy, installed by default); its default run takes about 2 minutes and
`--course-grid` 30+.

CI runs unit and integration tests only for the projects a PR touches, installing only their dependency groups.
A change to a shared file (`pyproject.toml`, `uv.lock`, workflows, `tests/shared`, ...) runs every project. When a
project gets its first tests, add it to `.github/projects.json` (a unit test and the CI plan job fail if you forget).
The integration `spark` session is started once per run with the start-up config (e.g. `spark.jars.packages`) of
only the projects whose tests were collected; declare a project's in `STARTUP_CONFIGS` in
`tests/integration/conftest.py`. With packages, the test session retries a failed start (download) up to 3 times.
