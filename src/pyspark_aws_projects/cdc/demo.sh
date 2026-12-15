#!/usr/bin/env bash
# Presentation demo: runs the crucial commands from README.md. Run from anywhere: bash <this file>
source "$(dirname "$0")/../../../scripts/demo_lib.sh"

COMPOSE=(docker compose -f docker-compose.test.yaml)
CDC=(uv run --env-file .env.example python -m pyspark_aws_projects.cdc)
PY=(uv run --env-file .env.example python -c)
PREFIX=ahmad_schema/Persons
LIST_BUCKETS='
import boto3
s3 = boto3.client("s3")
for bucket in ("cdc-temp", "cdc-final"):
    for obj in s3.list_objects_v2(Bucket=bucket).get("Contents", []):
        print("s3://" + bucket + "/" + obj["Key"])
'
SHOW_CHANGES="
import boto3
print(boto3.client('s3').get_object(Bucket='cdc-temp', Key='$PREFIX/20260101-000000000.csv')['Body'].read().decode())
"

title "Start moto (S3 + Glue emulator) with empty buckets"
run "${COMPOSE[@]}" up -d --wait --force-recreate moto

title "DMS simulator: full load + change file into the temp bucket"
run "${CDC[@]}" dms data/cdc/Dump

title "Change file (op, id, columns)"
run "${PY[@]}" "$SHOW_CHANGES"

title "Glue job on the full load -> first snapshot"
run "${CDC[@]}" job --s3_target_path_bucket cdc-temp --s3_target_path_key "$PREFIX/LOAD00000001.csv"

title "Glue job on the change file -> merged new snapshot"
run "${CDC[@]}" job --s3_target_path_bucket cdc-temp --s3_target_path_key "$PREFIX/20260101-000000000.csv"

title "Buckets after the pipeline"
run "${PY[@]}" "$LIST_BUCKETS"
