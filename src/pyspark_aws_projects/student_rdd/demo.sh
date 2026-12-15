#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

title "student_rdd: Student Data Analysis (RDD API)"
run uv run python -m pyspark_aws_projects.student_rdd data/StudentData.csv
