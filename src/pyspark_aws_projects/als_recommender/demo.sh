#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

OUT=output/als_recommender/recs
rm -rf "$OUT"

title "als_recommender: MovieLens ALS + CrossValidator (takes about 2 minutes)"
run uv run python -m pyspark_aws_projects.als_recommender data/ratings.csv data/movies.csv --output "$OUT"

title "Saved recommendations CSV, first rows"
run head -n 6 "$OUT"/part-*.csv
