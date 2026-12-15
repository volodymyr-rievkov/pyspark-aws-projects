# 5. etl_postgres: text -> word count -> Postgres (JDBC)
- **Tasks:** extract `WordData.txt` (`spark.read.text`), transform (`split` + `explode` + `groupBy.count`), load into a
  Postgres table over JDBC, then print a short summary with the top words. Postgres comes from
  `docker-compose.test.yaml` instead of RDS.
- **Deps groups:** `spark`, `postgres`. **Status:** implemented. Spec: `specs/etl-postgres/SPEC.md`.
- **Course bug fixed:** the course passes `.option("mode", "append")`, which is not the save mode, so the second run
  fails. Here `--mode` is passed to `.mode(...)`.

## Run
```
docker compose -f docker-compose.test.yaml up -d --wait
cp .env.example .env
uv run --env-file .env python -m pyspark_aws_projects.etl_postgres data/etl_postgres/WordData.txt
uv run --env-file .env python -m pyspark_aws_projects.etl_postgres data/etl_postgres/WordData.txt --mode append --top 5
```
- Copy `WordData.txt` into `data/etl_postgres/` first (see `data/README.md`). `.env` is gitignored; it holds the
  `ETL_POSTGRES_*` settings. Only `ETL_POSTGRES_PASSWORD` is required; the others default to the compose database.
- **`--mode overwrite`** (default) empties the table and refills it; the table itself survives.
  **`--mode append`** adds the rows, so running it twice doubles every count.
- **`--top N`** (default 10) sets how many top words are printed.
- The first run downloads the JDBC driver into the ivy cache, so it needs internet.

## Save modes (Spark 4.3)
| Mode | Table missing | Table exists |
|---|---|---|
| `errorifexists` (Spark's default) | create + insert | error |
| `append` | create + insert | insert |
| `overwrite` | create + insert | drop + create + insert |
| `overwrite` + `truncate=true` (used here) | create + insert | truncate + insert (table kept) |

## Optional: AWS RDS
Manual, costs money, not tested. Create a Postgres RDS instance (publicly accessible, inbound TCP 5432 from your IP),
run `CREATE SCHEMA etl;`, set `ETL_POSTGRES_URL=jdbc:postgresql://<endpoint>:5432/<db>` plus the user and password in
`.env`, run the same command, and delete the instance afterwards.

## Presentation demo
```
bash src/pyspark_aws_projects/etl_postgres/demo.sh
```
- Starts Postgres, loads with `overwrite` (361 rows), `append` (722 rows, checked with `psql`), then
  `overwrite` again (back to 361) and shows the top rows of `etl.word_counts`.
