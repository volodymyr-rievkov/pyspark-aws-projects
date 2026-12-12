# 5. etl_postgres: text -> word count -> Postgres (JDBC)
- **Tasks:** extract `WordData.txt`, transform (`split` + `explode` + `groupBy.count`), load via JDBC.
  Use Postgres from `docker-compose.test.yaml` instead of RDS. Course bug: use `.mode("append")`, not `.option("mode", ...)`.
- **Deps groups:** `spark`, `postgres`. **Status:** skeleton.
