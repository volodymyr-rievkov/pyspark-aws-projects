# pyspark-aws-projects

Hands-on PySpark and AWS projects (RDD, DataFrames, ALS, streaming, ETL, CDC), implemented test-first and tested locally with LocalStack.

## Layout
Six course projects (see the PySpark & AWS Udemy course), one subpackage each under `src/pyspark_aws_projects/`:
`student_rdd`, `employee_df`, `als_recommender`, `streaming`, `etl_postgres`, `cdc`. Each has a short `README.md`
(goal, data, tasks). All six projects are implemented.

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
