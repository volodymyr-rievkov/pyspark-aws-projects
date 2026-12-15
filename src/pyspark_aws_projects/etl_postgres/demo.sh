#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

COMPOSE=(docker compose -f docker-compose.test.yaml)
ETL=(uv run --env-file .env.example python -m pyspark_aws_projects.etl_postgres data/etl_postgres/WordData.txt)
SQL=("${COMPOSE[@]}" exec -T postgres psql -U etl -d etl -c)

title "Start Postgres (Docker)"
run "${COMPOSE[@]}" up -d --wait postgres

title "etl_postgres: extract -> word count -> load over JDBC (mode overwrite)"
run "${ETL[@]}"
run "${SQL[@]}" "SELECT COUNT(*) AS rows FROM etl.word_counts;"

title "Mode append adds the rows again (twice the rows)"
run "${ETL[@]}" --mode append --top 5
run "${SQL[@]}" "SELECT COUNT(*) AS rows FROM etl.word_counts;"

title "Mode overwrite truncates and refills the table"
run "${ETL[@]}" --top 5
run "${SQL[@]}" "SELECT word, count FROM etl.word_counts ORDER BY count DESC, word LIMIT 5;"
