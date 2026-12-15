# 6. cdc: full load + ongoing replication into S3 (capstone)
- **Flow:** `cdc dms` (DMS simulator) uploads a full load and a change file to the temp bucket; the S3 event reaches
  the Lambda, which starts the Glue job; the job (`cdc job`, run by hand locally) merges the file into a new snapshot
  in the final bucket. AWS is emulated by moto (S3 + Glue API) in Docker.
- **Deps groups:** `spark`, `aws`. **Status:** implemented. Spec: `specs/cdc/SPEC.md`.

```
data/cdc/Dump -(cdc dms)-> temp bucket: <prefix>/LOAD00000001.csv, <prefix>/20260101-000000000.csv
S3 event -> lambda_function.lambda_handler -> glue.start_job_run(--s3_target_path_key / --s3_target_path_bucket)
cdc job: download input + latest snapshot -> Spark merge on local files -> upload a NEW snapshot to the final bucket
```

## Run
```
docker compose -f docker-compose.test.yaml up -d --wait
uv run --env-file .env.example python -m pyspark_aws_projects.cdc dms data/cdc/Dump
uv run --env-file .env.example python -m pyspark_aws_projects.cdc job --s3_target_path_bucket cdc-temp \
    --s3_target_path_key ahmad_schema/Persons/LOAD00000001.csv
uv run --env-file .env.example python -m pyspark_aws_projects.cdc job --s3_target_path_bucket cdc-temp \
    --s3_target_path_key ahmad_schema/Persons/20260101-000000000.csv
```
- Copy `Dump` into `data/cdc/` first (see `data/README.md`). `.env.example` points boto3 at moto
  (`AWS_ENDPOINT_URL`, dummy keys) and names the buckets. Without `AWS_ENDPOINT_URL`, boto3 falls back to your
  `~/.aws` credentials and calls real AWS. moto keeps its state in memory only.
- Expected output on the course dump:
```
Uploaded 101 rows to s3://cdc-temp/ahmad_schema/Persons/LOAD00000001.csv
Uploaded 6 changes to s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv
```
```
Input: s3://cdc-temp/ahmad_schema/Persons/LOAD00000001.csv (full load)
Rows: 101
Snapshot: s3://cdc-final/snapshots/0001-LOAD00000001/
```
```
Input: s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv (changes: I=3 U=2 D=1)
Rows: 101 -> 103
Snapshot: s3://cdc-final/snapshots/0002-20260101-000000000/
```

## Merge rules
- A file named `LOAD*` is a full load: the snapshot is its rows. Any other file is a change file and needs a
  previous snapshot.
- Only the newest change per id counts; those ids are dropped from the snapshot, then the non-`D` changes are added.
  So `I` on an existing id updates it, `U` on a missing id inserts it, `D` on a missing id does nothing, and running
  the same change file twice gives the same rows.
- Rows without an id and unknown ops are errors; malformed CSV lines fail the Spark read.

## Snapshots
Each run writes a new folder `snapshots/<NNNN>-<file stem>/` (one sorted `part-*.csv` with a header) in the final
bucket; the next run reads the newest one. A failed run leaves the previous snapshot intact.

## Differences from the course
Set-based merge instead of a driver loop (no duplicate row on `I` of an existing id, no ignored `U`); a new snapshot
per run instead of overwriting the input; typed output with a header; strict CSV input; URL-decoded S3 event keys and
all records of an event handled.

## Optional: real AWS
Manual, costs money, not tested. Create the two buckets, a Glue job named `cdc-merge` with `MaxConcurrentRuns=1`,
and the Lambda from `lambda_function.py` (role: `glue:StartJobRun` + CloudWatch logs) with an S3 `ObjectCreated`
trigger on the temp bucket. For DMS use RDS MySQL with `binlog_format=ROW` and a task "full load + ongoing
replication" to the temp bucket. The Glue script cannot be this package as is (Glue runs Spark 3.5 / Python 3.11 and
uses `awsglue.getResolvedOptions`). Delete everything afterwards.

## Presentation demo
```
bash src/pyspark_aws_projects/cdc/demo.sh
```
- Recreates moto (empty buckets), runs `cdc dms`, prints the change file, runs the Glue job on the full load
  (101 rows) and on the change file (`I=3 U=2 D=1`, 101 -> 103), then lists both buckets.
