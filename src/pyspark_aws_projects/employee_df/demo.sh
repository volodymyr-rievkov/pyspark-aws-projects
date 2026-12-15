#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

OUT=output/employee_df/seniors
rm -rf "$OUT"

title "employee_df: Employee Data Analysis (DataFrame API)"
run uv run python -m pyspark_aws_projects.employee_df data/OfficeDataProject.csv --output "$OUT"

title "Saved CSV (employees older than 45), first rows"
run head -n 6 "$OUT"/part-*.csv
