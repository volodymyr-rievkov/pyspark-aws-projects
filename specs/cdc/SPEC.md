# cdc: full load + ongoing replication into S3 (course project 6, capstone)

## 1. Goal and scope

Port the course's CDC project (`Code/07-Project (CDC)/`: `Dump`, `lambda_function.py`, `Glue.py`) to a tested,
locally runnable project. AWS is emulated by **moto** (S3 + Glue API) in Docker. Nothing needs an AWS account.

```
data/cdc/Dump ──(cdc dms: DMS simulator)──► S3 temp bucket: <prefix>/LOAD00000001.csv, <prefix>/<changes>.csv
S3 event (JSON) ──► lambda_function.lambda_handler ──► glue.start_job_run(job, --s3_target_path_key/--bucket)
cdc job --s3_target_path_bucket B --s3_target_path_key K  (the "Glue job", run by hand locally)
   download K + latest snapshot ─► Spark merge on local files ─► upload a NEW snapshot to the final bucket
```

**Kept from the course:** the `Persons` table and the `Dump`, DMS's file layout (full load `LOAD*.csv` with rows
`id,FullName,City`; change files with rows `Op,id,FullName,City`, `Op ∈ {I,U,D}`, no header), the Lambda reading
bucket/key from the S3 event and calling `start_job_run` with `--s3_target_path_key` / `--s3_target_path_bucket`,
"`LOAD` in the file name = full load", the Glue job's argument names.

**Changed from the course (the improvements agreed for this project):**
1. **Set-based merge** instead of the driver loop over `collect()` (§3.3): keep the newest change per id, then
   anti-join + union. Fixes the course's duplicate row on an `I` for an existing id and the ignored `U` on a missing id.
2. **Never overwrite the input:** each run writes a **new** snapshot folder `snapshots/<NNNN>-<file stem>/` in the
   final bucket and the next run reads the newest one (§3.4). A failed run leaves the previous snapshot intact.
3. **Typed output with a header:** `id int, full_name string, city string`, CSV with a header row, sorted by `id`,
   one part file.
4. **Strict input:** CSVs are read with an explicit schema and `mode=FAILFAST`; unknown ops and empty ids are errors.
5. **S3 event keys are URL-decoded** (`urllib.parse.unquote_plus`); the course passes them raw. All records of the
   event are handled, not only `Records[0]`.

**Non-goals:** real AWS automation (README describes manual steps only, §10), running on real Glue (Glue 5 is
Spark 3.5 / Python 3.11; this repo is Spark 4.3 / Python 3.13), emulating DMS or MySQL, S3 → Lambda notification
wiring (moto would need Docker-in-Docker for Lambda), several CDC files per run, concurrent runs (documented: Glue
`MaxConcurrentRuns=1`), more than one source table, `hadoop-aws`/`s3a://` (Spark only touches local files).

## 2. Background (verified 2026-12-15)

- **moto 5.2.7** (`motoserver/moto:5.2.7` image, 107 MB, has `curl`): `glue.start_job_run` on an unknown job raises
  `ClientError` code `EntityNotFoundException`; on a created job it returns a `JobRunId` and `get_job_runs` returns the
  `Arguments` given. `MaxConcurrentRuns` is **not** enforced (two runs start). S3 `list_objects_v2` with
  `Delimiter="/"` returns `CommonPrefixes`; `head_bucket` on a missing bucket raises `ClientError` code `404`.
  `GET /moto-api/` returns 200. boto3 1.45 honours `AWS_ENDPOINT_URL` from the environment for every client.
- **Spark 4.3:** `spark.read.schema(s).option("mode", "FAILFAST").csv(p)` raises `Py4JJavaError` containing
  `MALFORMED_RECORD_IN_PARSING` for a wrong column count or a non-integer id; an empty file gives 0 rows; quoted
  fields with commas (`"Cy, Jr"`) parse. `monotonically_increasing_id()` right after the read numbers rows in file
  order (ids grow with partition index, partitions follow file offsets). `repartition(1).sortWithinPartitions("id")`
  then `.write.option("header", True).csv(dir)` writes one `part-00000-*.csv` (plus `_SUCCESS` and `.crc` files);
  an empty frame still writes a part file holding only the header. Writing to an existing folder raises
  `AnalysisException` `[PATH_ALREADY_EXISTS]`.
- **`data/cdc/Dump`** (copied from the course, ASCII, LF, 121 lines): `CREATE SCHEMA`, a multi-line `CREATE TABLE`,
  101 one-line `INSERT`s (ids 0–100), a `Select ... "Denver";` line, blank lines, the marker line
  `///////////////////// Commands for CDC`, a `Select` line without `;`, then 6 statements: `update ... set FullName =
  'ABC XYZ' where PersonId = 7;`, `INSERT` 130/131/132, the same `update` for 8, `DELETE ... where PersonId = 10;`.
  No name contains a quote.

## 3. Behavior

### 3.1 DMS simulator (`cdc dms <dump>`)

Reads the dump line by line. Lines before the marker build the **initial table**; lines after it are **changes**
applied in order to the same table, each producing one change row as DMS would. Recognised statements
(case-insensitive keywords, one statement per line, any `<schema>.<table>` name):

| Statement | Initial part | Change part |
|---|---|---|
| `INSERT INTO s.t VALUES (<id>,'<name>','<city>');` | add the row | add the row; change `I` + the new row |
| `UPDATE s.t SET <FullName\|City> = '<value>' WHERE PersonId = <id>;` | update the row | update; change `U` + the full new row |
| `DELETE FROM s.t WHERE PersonId = <id>;` | delete the row | delete; change `D` + the deleted row |

- Every other line (blank, `CREATE`, `Select`, `);`, column lines) is ignored.
- `INSERT` of an id that exists → `ValueError("line <n>: duplicate id <id>")` (MySQL would reject it).
- `UPDATE`/`DELETE` of a missing id → no effect and no change row (MySQL updates 0 rows, so DMS writes nothing).
- No marker line → `ValueError("change marker not found: Commands for CDC")`.
- Output: the full-load CSV (initial rows ordered by id) and the changes CSV (statement order), both without a
  header, written with Python's `csv` module (`lineterminator="\n"`, minimal quoting). An empty part gives an empty
  file. Both are uploaded to the temp bucket (created if missing) under `ahmad_schema/Persons/` as
  `LOAD00000001.csv` and `20260101-000000000.csv` (fixed names; a second run overwrites them).

### 3.2 Lambda (`lambda_function.lambda_handler`)

For every record in `event["Records"]`: bucket = `s3.bucket.name`, key = `unquote_plus(s3.object.key)`, then
`glue.start_job_run(JobName=<job>, Arguments={"--s3_target_path_key": key, "--s3_target_path_bucket": bucket})`.
Job name: env `CDC_GLUE_JOB_NAME`, default `cdc-merge`. Returns `{"statusCode": 200, "body": json.dumps({"job_run_ids":
[...]})}`. An event without a non-empty `Records` list → `ValueError("not an S3 event: no Records")`. Glue errors
(`EntityNotFoundException`, ...) propagate (Lambda then reports the failure). The module imports only `json`, `os`,
`urllib.parse`, `boto3` so it can be pasted into a real Lambda as is.

### 3.3 Merge (the Glue job's core)

- **Full load** (file name starts with `LOAD`): the snapshot is the load file's rows. Previous snapshots are ignored.
- **Change file:** needs a previous snapshot (else `ValueError("no snapshot in s3://<final>/snapshots/ yet; process a
  LOAD file first")`). Number the change rows in file order, keep the newest row per id, drop those ids from the
  current snapshot (left anti-join), then add the kept rows whose op is not `D`. Consequences: `I` on an existing id
  updates it; `U` on a missing id inserts it; `D` on a missing id does nothing; several changes to one id → the last
  wins; running the same change file twice gives the same rows.
- Rows with an empty id (load or changes) → `ValueError("<n> rows without an id in s3://<bucket>/<key>")`. An op
  outside `I`/`U`/`D` (including empty) → `ValueError("unknown change operations in s3://<bucket>/<key>: <ops>")`
  with `<ops>` = `", ".join(sorted(str(op) for op in unknown))`. Malformed CSV lines → Spark's `Py4JJavaError`
  propagates (§6).

### 3.4 Snapshots in the final bucket

Key layout: `snapshots/<NNNN>-<stem>/part-....csv`, `NNNN` = 4-digit run number (1 + the number of the newest
existing snapshot, 1 when none), `stem` = the input file name without `.csv`. "Newest" = the greatest
`CommonPrefixes` entry under `snapshots/` (zero padding makes string order = number order; more than 9999 runs is
out of scope). Only `part-*.csv` files are uploaded. The final bucket is created if missing.

### 3.5 Run report (stdout of `cdc job`)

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
Op counts are raw change rows per op (before "newest per id"). Each line ends in `\n`.

`cdc dms` prints, one line per upload:
```
Uploaded 101 rows to s3://cdc-temp/ahmad_schema/Persons/LOAD00000001.csv
Uploaded 6 changes to s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv
```

## 4. Architecture

```
docker-compose.test.yaml               + service `moto` (§8.2)
.env.example                           + CDC_* and AWS_* lines (§5.2)
src/pyspark_aws_projects/cdc/
├── __init__.py          (exists, keep empty)
├── README.md            (exists, rewrite, §10)
├── __main__.py          CLI with subcommands `dms` and `job`
├── models.py            Person, Change, OpCounts, RunSummary
├── settings.py          CdcSettings, load_settings (pure)
├── dms.py               dump parsing, table updates, CSV rendering (pure)
├── snapshots.py         key helpers: is_full_load, latest_snapshot, next_snapshot, s3_uri (pure)
├── changes.py           to_op_counts (pure)
├── report.py            format_run, format_upload (pure)
├── merge.py             Spark wrappers: schemas, read_source, read_snapshot, apply_changes, count_ops,
│                        count_missing_ids, write_snapshot
├── storage.py           boto3 S3 wrappers: ensure_bucket, object_exists, upload_text, download_file,
│                        list_snapshots, download_snapshot, upload_snapshot
├── job.py               run_job: orchestrates storage + merge for one input file
└── lambda_function.py   lambda_handler (self-contained)
```

Dependency direction: `__main__` → `job`, `dms`, `report`, `settings`, `storage`, `common.*`. `job` → `merge`,
`storage`, `snapshots`, `changes`, `models`. `merge` → `models` (the op constants). `storage` → `snapshots`.
`dms`, `changes`, `report` → `models`. `lambda_function` → nothing in the repo. Nothing imports `__main__`.

### 4.1 Hard rules

1. The Spark rules of `specs/streaming/SPEC.md` §4.1 rule 1 hold: no `first()`, `take()`, `head()`, `top()`,
   `takeOrdered()`, `isEmpty()`, `show()`, `toPandas()` in `src/` or tests; `from pyspark.sql import functions as
   sf`; columns through constants; no `print()`; `DataFrame`/`SparkSession`/`Row` and boto3 client types under
   `if TYPE_CHECKING:` as string annotations.
2. boto3 clients are created only in `__main__` and `lambda_function` (`boto3.client("s3")`, `boto3.client("glue")`);
   every other function receives the client. No endpoint, region or credentials in code: boto3 reads `AWS_*` env.
3. No real AWS credentials anywhere (the `detect-aws-credentials` hook stays green). The moto values are `testing`.
4. Every sort order is fully determined (snapshots by `id`).

## 5. Modules, signatures and behavior

Signatures are exact; code fully typed (mypy strict, also tests); docstrings ≤ 3 lines; complexity ≤ 5.

### 5.1 `models.py`

```python
INSERT, UPDATE, DELETE = "I", "U", "D"

@dataclass(frozen=True, slots=True)
class Person:
    id: int
    full_name: str
    city: str

@dataclass(frozen=True, slots=True)
class Change:
    op: str              # INSERT | UPDATE | DELETE
    person: Person       # the new row (I, U) or the deleted row (D)

@dataclass(frozen=True, slots=True)
class OpCounts:
    inserts: int
    updates: int
    deletes: int

@dataclass(frozen=True, slots=True)
class RunSummary:
    source: str                         # s3://bucket/key of the input
    snapshot: str                       # s3://final/snapshots/NNNN-stem/
    rows: int                           # rows in the new snapshot
    changes: OpCounts | None = None     # None for a full load
    previous_rows: int | None = None    # None for a full load
```

### 5.2 `settings.py` (pure) and `.env.example`

```python
TEMP_BUCKET_ENV = "CDC_TEMP_BUCKET"
FINAL_BUCKET_ENV = "CDC_FINAL_BUCKET"
DEFAULT_TEMP_BUCKET = "cdc-temp"
DEFAULT_FINAL_BUCKET = "cdc-final"

@dataclass(frozen=True, slots=True)
class CdcSettings:
    temp_bucket: str
    final_bucket: str

def load_settings(environ: Mapping[str, str]) -> CdcSettings   # environ.get(NAME) or DEFAULT ("" = unset)
```

`lambda_function.py` owns `JOB_NAME_ENV = "CDC_GLUE_JOB_NAME"`, `DEFAULT_JOB_NAME = "cdc-merge"`.

Lines appended to `.env.example` (comment line above each, no inline comments):

```
# cdc: S3 bucket the DMS simulator uploads to (default: cdc-temp)
CDC_TEMP_BUCKET=cdc-temp
# cdc: S3 bucket the job writes snapshots to (default: cdc-final)
CDC_FINAL_BUCKET=cdc-final
# cdc: Glue job the Lambda starts (default: cdc-merge)
CDC_GLUE_JOB_NAME=cdc-merge
# cdc: read by boto3; the moto service of docker-compose.test.yaml (remove for real AWS)
AWS_ENDPOINT_URL=http://localhost:5000
# cdc: read by boto3; moto accepts any value (use your own profile for real AWS, never commit keys)
AWS_ACCESS_KEY_ID=testing
# cdc: read by boto3; moto accepts any value
AWS_SECRET_ACCESS_KEY=testing
# cdc: read by boto3; region of the buckets and the Glue job
AWS_DEFAULT_REGION=us-east-1
```

### 5.3 `dms.py` (pure)

```python
CDC_MARKER = "Commands for CDC"
TABLE_PREFIX = "ahmad_schema/Persons/"
LOAD_FILE = "LOAD00000001.csv"
CHANGES_FILE = "20260101-000000000.csv"
COLUMNS = {"fullname": "full_name", "city": "city"}   # SQL column (lower case) -> Person field

@dataclass(frozen=True, slots=True)
class Insert:
    person: Person
@dataclass(frozen=True, slots=True)
class Update:
    id: int
    field: str          # a COLUMNS value
    value: str
@dataclass(frozen=True, slots=True)
class Delete:
    id: int
type Statement = Insert | Update | Delete

@dataclass(frozen=True, slots=True)
class DumpContents:
    load: list[Person]       # ordered by id
    changes: list[Change]    # statement order

def parse_statement(line: str) -> Statement | None
    # three compiled regexes (re.IGNORECASE), matched against line.strip():
    # INSERT INTO \w+\.\w+ VALUES \((\d+),'([^']*)','([^']*)'\);
    # UPDATE \w+\.\w+ SET (FullName|City) = '([^']*)' WHERE PersonId = (\d+);
    # DELETE FROM \w+\.\w+ WHERE PersonId = (\d+);
    # no match -> None
def apply_statement(table: dict[int, Person], statement: Statement, line_number: int) -> Change | None
    # mutates table per §3.1; returns the change row (or None for a no-op)
def read_dump(text: str) -> DumpContents
    # split at the first line containing CDC_MARKER (ValueError if none); apply the initial part, snapshot
    # sorted(table.values(), key=id) as load, then apply the change part collecting non-None changes
def load_csv(persons: Sequence[Person]) -> str       # rows id,full_name,city
def changes_csv(changes: Sequence[Change]) -> str     # rows op,id,full_name,city
```

Line numbers in errors are 1-based over the whole text.

### 5.4 `snapshots.py` (pure)

```python
SNAPSHOT_PREFIX = "snapshots/"
LOAD_PREFIX = "LOAD"

def is_full_load(key: str) -> bool             # PurePosixPath(key).name.startswith(LOAD_PREFIX)
def latest_snapshot(prefixes: Sequence[str]) -> str | None      # max(prefixes) or None
def next_snapshot(prefixes: Sequence[str], source_key: str) -> str
    # latest -> int(latest.removeprefix(SNAPSHOT_PREFIX)[:4]) + 1, else 1
    # f"{SNAPSHOT_PREFIX}{number:04d}-{PurePosixPath(source_key).stem}/"
def s3_uri(bucket: str, key: str) -> str        # f"s3://{bucket}/{key}"
```

### 5.5 `changes.py` (pure)

```python
def to_op_counts(rows: "Sequence[Row]", source: str) -> OpCounts
    # rows: (OP, COUNT) from count_ops; ops outside {I,U,D} (None included) -> ValueError (§3.3);
    # missing ops count 0
```

### 5.6 `report.py` (pure)

```python
def format_run(summary: RunSummary) -> str          # §3.5, 3 lines
def format_upload(count: int, noun: str, uri: str) -> str   # "Uploaded <count> <noun> to <uri>\n"
```

### 5.7 `merge.py` (Spark wrappers)

```python
ID, FULL_NAME, CITY, OP = "id", "full_name", "city", "op"
SEQ, RANK = "seq", "rank"          # helper columns of apply_changes
COUNT = "count"
PERSON_COLUMNS = (ID, FULL_NAME, CITY)
PERSON_SCHEMA = StructType([StructField(ID, IntegerType()), StructField(FULL_NAME, StringType()),
                            StructField(CITY, StringType())])
CHANGE_SCHEMA = StructType([StructField(OP, StringType()), *PERSON_SCHEMA.fields])

def read_source(spark: "SparkSession", path: str, schema: StructType) -> "DataFrame"
    # spark.read.schema(schema).option("mode", "FAILFAST").csv(path)
def read_snapshot(spark: "SparkSession", path: str) -> "DataFrame"
    # spark.read.schema(PERSON_SCHEMA).option("mode", "FAILFAST").option("header", True).csv(path)
def apply_changes(current: "DataFrame", changes: "DataFrame") -> "DataFrame"
    """Apply the newest change per id to the current rows (§3.3)."""
    # latest = (changes.withColumn(SEQ, sf.monotonically_increasing_id())
    #     .withColumn(RANK, sf.row_number().over(Window.partitionBy(ID).orderBy(sf.col(SEQ).desc())))
    #     .filter(sf.col(RANK) == 1))
    # return current.join(latest, ID, "left_anti").unionByName(
    #     latest.filter(sf.col(OP) != DELETE).select(*PERSON_COLUMNS))
def count_ops(changes: "DataFrame") -> "list[Row]"        # changes.groupBy(OP).count().collect()
def count_missing_ids(frame: "DataFrame") -> int           # frame.filter(sf.col(ID).isNull()).count()
def write_snapshot(frame: "DataFrame", path: str) -> None
    # frame.repartition(1).sortWithinPartitions(ID).write.option("header", True).csv(path)  (errorifexists)
```

### 5.8 `storage.py` (boto3 wrappers; clients typed with `mypy_boto3_s3.S3Client`)

```python
PART_GLOB = "part-*.csv"
NOT_FOUND = ("404", "NoSuchKey", "NoSuchBucket")

def ensure_bucket(s3, bucket: str) -> None
    # head_bucket; ClientError with code in NOT_FOUND -> create_bucket(Bucket=bucket); other errors re-raise
def object_exists(s3, bucket: str, key: str) -> bool
    # head_object; NOT_FOUND code -> False; other errors re-raise
def upload_text(s3, bucket: str, key: str, text: str) -> None     # put_object(Body=text.encode())
def download_file(s3, bucket: str, key: str, target: Path) -> None # mkdir parents; s3.download_file
def list_snapshots(s3, bucket: str) -> list[str]
    # paginator list_objects_v2(Prefix=SNAPSHOT_PREFIX, Delimiter="/"): all CommonPrefixes' Prefix values;
    # ClientError with code NoSuchBucket -> [] (first run, final bucket not created yet); other errors re-raise
def download_snapshot(s3, bucket: str, prefix: str, folder: Path) -> None
    # every object under prefix -> folder / PurePosixPath(key).name
def upload_snapshot(s3, folder: Path, bucket: str, prefix: str) -> None
    # sorted(folder.glob(PART_GLOB)) -> upload_file to prefix + name
```

### 5.9 `job.py`

```python
def run_job(spark: "SparkSession", s3: "S3Client", final_bucket: str, bucket: str, key: str, workdir: Path)
        -> RunSummary
    # source = s3_uri(bucket, key); prefixes = list_snapshots(s3, final_bucket)
    # input = workdir/"input"/name; download_file
    # frame, changes, previous = _full_load(...) if is_full_load(key) else _apply_file(...)
    # missing = count_missing_ids(<the read input>) -> ValueError (§3.3)
    # target = next_snapshot(prefixes, key); write_snapshot(frame, str(workdir/"output"));
    # ensure_bucket(s3, final_bucket); upload_snapshot(...); rows = frame.count()
    # return RunSummary(source, s3_uri(final_bucket, target), rows, changes, previous)
```

Split into private helpers so each stays ≤ ~40 lines and complexity ≤ 5:
`_full_load(spark, input_path, source) -> tuple[DataFrame, None, None]` (`source` names the file in the id-check
error) and
`_apply_file(spark, s3, final_bucket, prefixes, input_path, source, workdir) -> tuple[DataFrame, OpCounts, int]`
(raises the no-snapshot error, downloads the latest snapshot to `workdir/"current"`, validates ids and ops, returns
`apply_changes(...)`, `to_op_counts(...)`, `current.count()`). The id check runs on the input frame (load or changes)
before anything is written. Order inside a run: download, validate, write locally, upload.

### 5.10 `lambda_function.py`

```python
JOB_NAME_ENV = "CDC_GLUE_JOB_NAME"
DEFAULT_JOB_NAME = "cdc-merge"
KEY_ARG = "--s3_target_path_key"
BUCKET_ARG = "--s3_target_path_bucket"

def job_arguments(event: Mapping[str, Any]) -> list[dict[str, str]]     # §3.2; ValueError without Records
def lambda_handler(event: Mapping[str, Any], context: object) -> dict[str, Any]
    # glue = boto3.client("glue"); name = os.environ.get(JOB_NAME_ENV) or DEFAULT_JOB_NAME
    # ids = [glue.start_job_run(JobName=name, Arguments=a)["JobRunId"] for a in job_arguments(event)]
```

### 5.11 `__main__.py`

```python
APP_NAME = "cdc"

def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace
    # subparsers (dest="command", required=True):
    #   dms  <dump>                        help: SQL dump to replay, e.g. data/cdc/Dump
    #   job  --s3_target_path_bucket B --s3_target_path_key K   (both required; the Glue job's arguments)
def run_dms(path: str, settings: CdcSettings, s3: "S3Client") -> int
    # not a file -> stderr "error: input file not found: <path>", 1
    # read_dump ValueError -> stderr "error: <msg>", 1
    # ensure_bucket(temp); upload LOAD and CHANGES under TABLE_PREFIX; stdout two format_upload lines; 0
def run_glue_job(bucket: str, key: str, settings: CdcSettings, s3: "S3Client") -> int
    # not object_exists -> stderr "error: input not found: s3://<bucket>/<key>", 1 (no Spark started)
    # spark = create_spark_session(APP_NAME)
    # try:
    #     with TemporaryDirectory(ignore_cleanup_errors=True) as workdir:
    #         summary = run_job(spark, s3, settings.final_bucket, bucket, key, Path(workdir))
    # except ValueError as exc: stderr f"error: {exc}\n"; return 1
    # finally: spark.stop()
    # stdout format_run(summary); return 0
def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int
    # settings = load_settings(os.environ if environ is None else environ); s3 = boto3.client("s3")
    # dispatch on args.command

if __name__ == "__main__":
    raise SystemExit(main())
```

Usage (with `.env` from `.env.example` and moto running):
```
uv run --env-file .env python -m pyspark_aws_projects.cdc dms data/cdc/Dump
uv run --env-file .env python -m pyspark_aws_projects.cdc job --s3_target_path_bucket cdc-temp \
    --s3_target_path_key ahmad_schema/Persons/LOAD00000001.csv
uv run --env-file .env python -m pyspark_aws_projects.cdc job --s3_target_path_bucket cdc-temp \
    --s3_target_path_key ahmad_schema/Persons/20260101-000000000.csv
```

## 6. Error contract

| Input | Behavior |
|---|---|
| `dms` path missing or a folder | stderr `error: input file not found: <path>`, exit 1, no AWS call |
| Dump without the marker / duplicate insert id | stderr `error: <ValueError text>`, exit 1, nothing uploaded |
| `job` key not in the bucket (or bucket missing) | stderr `error: input not found: s3://<b>/<k>`, exit 1, Spark not started |
| Change file, no snapshot yet | stderr `error: no snapshot in s3://<final>/snapshots/ yet; process a LOAD file first`, exit 1 |
| Rows without id / unknown ops | stderr `error: <§3.3 text>`, exit 1, nothing uploaded |
| Malformed CSV line | `Py4JJavaError` (`MALFORMED_RECORD_IN_PARSING`) propagates after `spark.stop()`, nothing uploaded |
| moto/AWS unreachable | `botocore.exceptions.EndpointConnectionError` propagates |
| Missing subcommand/option | argparse usage error, exit 2 |
| Lambda: no `Records` / empty | `ValueError("not an S3 event: no Records")` |
| Lambda: unknown Glue job | `ClientError` (`EntityNotFoundException`) propagates |
| Empty change file | snapshot = previous rows, `I=0 U=0 D=0` |
| Empty load file | snapshot with 0 rows (header-only part file) |

## 7. Testing

**No CDC test skips and no test reads `data/`.** Tests build their own input (constants and factories). Spark
write tests need `HADOOP_HOME` on Windows; they do **not** use the `local_writes` skip fixture and fail without it.
moto tests fail (never skip) when moto isn't running.

### 7.1 Layout

```
tests/
├── shared/
│   ├── constants.py            + CDC_* constants (§7.3), MOTO_ENV
│   ├── env_example.py          new: read_env_example() -> dict[str, str] (moved from the etl settings test)
│   └── factories/cdc.py        PersonFactory, ChangeFactory, RunSummaryFactory, CdcSettingsFactory, S3EventFactory
├── unit/pyspark_aws_projects/
│   ├── etl_postgres/settings_test.py   uses read_env_example; asserts only ETL_POSTGRES_* names (requirement change)
│   └── cdc/                            (delete .gitkeep)
│       ├── conftest.py         `functions` + `window` (patch merge.sf / merge.Window), `s3_mock`, `cli_mocks`
│       ├── settings_test.py  dms_test.py  snapshots_test.py  changes_test.py  report_test.py
│       ├── merge_test.py  storage_test.py  job_test.py  lambda_function_test.py  main_test.py
├── unit/scripts/select_projects_test.py   `postgres` flag -> `services` (requirement change, §8.3)
└── integration/
    ├── conftest.py             + `moto` (session), `s3`, `glue`, `buckets`, `aws_env`
    ├── cdc_dms_spark_test.py           dms CSV text ↔ Spark read_source
    ├── cdc_merge_spark_test.py         merge wrappers ↔ Spark
    ├── cdc_storage_s3_test.py          storage ↔ moto S3
    ├── cdc_lambda_glue_test.py         lambda_handler ↔ moto Glue
    ├── cdc_job_s3_test.py              run_job ↔ Spark + moto S3 (the course scenario, end to end per file)
    └── cdc_cli_subprocess_test.py      CLI ↔ Python subprocess (+ moto)
```

`models.py` has no logic and no test file.

### 7.2 Fixtures (exact)

**`tests/shared/constants.py`:** `MOTO_ENDPOINT = "http://localhost:5000"`, `MOTO_ENV = {"AWS_ENDPOINT_URL":
MOTO_ENDPOINT, "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing", "AWS_DEFAULT_REGION":
"us-east-1"}` (the `.env.example` values; the settings test checks they match).

**`tests/integration/conftest.py`:**
```python
@pytest.fixture(scope="session")
def moto() -> Iterator[None]
    # GET MOTO_ENDPOINT + "/moto-api/" (urllib, timeout 5); URLError -> pytest.fail("moto is not reachable at
    # localhost:5000. Start it with: docker compose -f docker-compose.test.yaml up -d --wait", pytrace=False)
    # yield; then POST MOTO_ENDPOINT + "/moto-api/reset"
@pytest.fixture
def aws_env(moto, mocker) -> None          # mocker.patch.dict(os.environ, MOTO_ENV)
@pytest.fixture
def s3(aws_env) -> S3Client                # boto3.client("s3")
@pytest.fixture
def glue(aws_env) -> GlueClient            # boto3.client("glue")
@pytest.fixture
def buckets(s3) -> CdcSettings
    # CdcSettingsFactory.build(temp_bucket=f"cdc-temp-{hex8}", final_bucket=f"cdc-final-{hex8}"); creates temp only
```

**Unit `cdc/conftest.py`:** `functions` (`mocker.patch.object(merge, "sf")`), `window`
(`mocker.patch.object(merge, "Window")`), `s3_mock` (`mocker.MagicMock(name="s3")`), `cli_mocks` (patches in
`__main__`: `boto3`, `create_spark_session`, `object_exists` returning `True`, `run_job` returning `CDC_SAMPLE_RUN`,
`ensure_bucket`, `upload_text` (so tests assert the exact bodies and keys); `read_dump` stays real).

### 7.3 Sample data (constants; literals are what's tested)

`CDC_SAMPLE_DUMP` (str), shaped like the real dump with 4 initial rows and the course's 6 change statements:
```
CREATE SCHEMA ahmad_schema;
CREATE TABLE ahmad_schema.Persons (
    PersonID int,
    FullName varchar(255),
    City varchar(255),
    PRIMARY KEY (PersonID)
);
INSERT INTO ahmad_schema.Persons VALUES (7,'Rosa Huff','Phoenix');
INSERT INTO ahmad_schema.Persons VALUES (8,'Clayton Jennings','Denver');
INSERT INTO ahmad_schema.Persons VALUES (10,'Jack Hicks','Houston');
INSERT INTO ahmad_schema.Persons VALUES (11,'Francis Davidson','Austin');

Select * from ahmad_schema.Persons where City like "Denver";

///////////////////// Commands for CDC
Select * from ahmad_schema.Persons
update ahmad_schema.Persons set FullName = 'ABC XYZ' where PersonId = 7;
INSERT INTO ahmad_schema.Persons VALUES (130,'Alica Bing','New York');
INSERT INTO ahmad_schema.Persons VALUES (131,'Malinda Bing','Detroit');
INSERT INTO ahmad_schema.Persons VALUES (132,'Chandler Bing','Portland');
update ahmad_schema.Persons set FullName = 'ABC XYZ' where PersonId = 8;
DELETE FROM ahmad_schema.Persons where PersonId = 10;
```
`CDC_SAMPLE_LOAD_CSV`:
```
7,Rosa Huff,Phoenix
8,Clayton Jennings,Denver
10,Jack Hicks,Houston
11,Francis Davidson,Austin
```
`CDC_SAMPLE_CHANGES_CSV`:
```
U,7,ABC XYZ,Phoenix
I,130,Alica Bing,New York
I,131,Malinda Bing,Detroit
I,132,Chandler Bing,Portland
U,8,ABC XYZ,Denver
D,10,Jack Hicks,Houston
```
`CDC_SAMPLE_LOAD` / `CDC_SAMPLE_CHANGES` = the same as `Person`/`Change` lists (factories).
`CDC_SAMPLE_RESULT` (sorted by id): `7 ABC XYZ Phoenix`, `8 ABC XYZ Denver`, `11 Francis Davidson Austin`,
`130 Alica Bing New York`, `131 Malinda Bing Detroit`, `132 Chandler Bing Portland`.
`CDC_SAMPLE_SNAPSHOT_CSV` = `"id,full_name,city\n"` + those 6 rows as CSV lines.
`CDC_SAMPLE_RUN` = `RunSummaryFactory.build()` = `RunSummary("s3://cdc-temp/ahmad_schema/Persons/20260101-000000000.csv",
"s3://cdc-final/snapshots/0002-20260101-000000000/", 6, OpCounts(3, 2, 1), 4)`.

**Edge set** (verified on Spark 4.3, 2026-12-15): current `1,Ann,Oslo` / `2,Bob,Rome` / `3,"Cy, Jr",Kyiv`; changes
`U,1,Ann B,Oslo` `I,4,Dan,Lima` `U,4,Dan X,Lima` `D,2,Bob,Rome` `I,2,Bob2,Rome` `D,9,Zed,Nowhere` `U,8,Eve,Bern`
`D,3,"Cy, Jr",Kyiv` → `1 Ann B Oslo`, `2 Bob2 Rome`, `4 Dan X Lima`, `8 Eve Bern`; op counts `I=2 U=3 D=3`.

### 7.4 What each test file must cover

- **settings_test:** empty mapping → defaults (= `CdcSettingsFactory.build()`); each var set → used; `""` →
  default. `.env.example`: `CDC_*` names = `{TEMP_BUCKET_ENV, FINAL_BUCKET_ENV, JOB_NAME_ENV}` with the defaults as
  values; the `AWS_*` entries equal `MOTO_ENV`.
- **etl settings_test (changed):** uses `read_env_example()`; asserts the `ETL_POSTGRES_*` subset (said in commit body).
- **dms_test:** `parse_statement` for each statement kind, lower/upper case keywords, extra spaces around the line,
  `City` updates, and `None` for `Select`, blank, `CREATE`, `);`, a column line. `apply_statement`: insert, update
  each field, delete, update/delete of a missing id → `None` and table unchanged, duplicate insert → `ValueError`
  with the line number. `read_dump(CDC_SAMPLE_DUMP)` → `CDC_SAMPLE_LOAD`, `CDC_SAMPLE_CHANGES`; no marker →
  `ValueError`; statements before the marker (update/delete) shape the load and produce no change; marker with no
  changes → `changes == []`; unordered inserts → load sorted by id. `load_csv`/`changes_csv` give the sample CSVs;
  a name with a comma is quoted; empty input → `""`.
- **snapshots_test:** `is_full_load` (`LOAD00000001.csv`, `a/b/LOAD1.csv` true; `20260101-000000000.csv` and
  `a/LOAD/x.csv` false: only the file name counts); `latest_snapshot([])` is `None`, unordered
  list → max; `next_snapshot([], "p/LOAD00000001.csv") == "snapshots/0001-LOAD00000001/"`, after `0009-x/` → `0010-`;
  `s3_uri`.
- **changes_test:** all three ops; missing ops → 0; empty rows → `OpCounts(0,0,0)`; unknown op and `None` op →
  `ValueError` naming the source and the sorted ops.
- **report_test:** both §3.5 runs (exact text, from `RunSummaryFactory`), `format_upload`.
- **merge_test (unit, mocks):** each wrapper's call chain with plain values: options, schema, header, the window
  (`Window.partitionBy(ID).orderBy(...)`), `left_anti`, `unionByName`, filter on `OP != DELETE`, `repartition(1)`,
  `sortWithinPartitions(ID)`, `option("header", True)`, `csv(path)`.
- **storage_test (unit, `s3_mock`):** `ensure_bucket` existing / missing for each NOT_FOUND code / other error
  re-raised (real `botocore.exceptions.ClientError` objects); `object_exists` true/false/re-raise; `upload_text`
  encodes UTF-8; `download_file` creates the parent folder (`tmp_path`); `list_snapshots` over two pages and a page
  without `CommonPrefixes`, `NoSuchBucket` → `[]`, other error re-raised; `download_snapshot` names; `upload_snapshot` uploads only `part-*.csv`, sorted.
- **job_test (unit):** patch `storage`/`merge` functions in `job`; full load path (no snapshot download, previous
  `None`), change path (latest snapshot downloaded to `workdir/"current"`, `apply_changes(current, changes)`),
  no snapshot → `ValueError` before any write, missing ids → `ValueError` and nothing written/uploaded, write happens
  before upload, the target from `next_snapshot`.
- **lambda_function_test:** one record → one `start_job_run` with exact arguments; URL-encoded key
  (`a%2Fb+c.csv` → `a/b c.csv`); two records → two runs, ids in the body; `CDC_GLUE_JOB_NAME` set / `""` / unset
  (`mocker.patch.dict(os.environ, ...)`); `{}` and `{"Records": []}` → `ValueError`; a Glue `ClientError`
  propagates. Patch `lambda_function.boto3`.
- **main_test (`cli_mocks`):** `dms` on `CDC_SAMPLE_DUMP` written to `tmp_path`: uploads the two exact bodies to
  the exact keys, ensures the temp bucket, prints the two lines; missing file / folder → exit 1, no AWS call; bad dump
  → exit 1 with the message. `job`: object missing → exit 1, no Spark; success → prints `format_run(CDC_SAMPLE_RUN)`,
  `run_job` called with the final bucket, Spark stopped; `ValueError` → exit 1, `error: ...`, Spark stopped;
  other exceptions propagate after `stop()`. No subcommand / missing option → `SystemExit` 2. Default `environ` is
  `os.environ`.
- **select_projects_test:** the exact-dict assertion uses `"services"` instead of `"postgres"`; groups
  `["spark", "aws"]` and `["spark", "postgres"]` → `services: True`; `["spark"]` → `False`.
- **cdc_dms_spark_test (`spark`, `tmp_path`):** `read_source(LOAD csv, PERSON_SCHEMA)` and `(CHANGES csv,
  CHANGE_SCHEMA)` give the sample rows (typed `id`); a quoted comma survives; a 3-column line read as changes, a
  4-column line read as a load, and `x,Ann,Oslo` raise `Py4JJavaError` containing `MALFORMED_RECORD_IN_PARSING`.
- **cdc_merge_spark_test (`spark`, `tmp_path`):** `apply_changes` on the sample → `CDC_SAMPLE_RESULT`; on the edge
  set → its result; empty changes → current unchanged; applying the sample changes twice = once. `count_ops` +
  `to_op_counts` on both sets. `count_missing_ids` on a file with an empty id field → 1. `write_snapshot` →
  folder's single `part-*.csv` equals `CDC_SAMPLE_SNAPSHOT_CSV`; empty frame → header only; writing twice to the
  same folder → `AnalysisException` with `PATH_ALREADY_EXISTS`. `read_snapshot` round-trips the written folder.
- **cdc_storage_s3_test (`s3`, `buckets`, `tmp_path`):** `ensure_bucket` creates and is idempotent; `object_exists`
  true/false (missing key, missing bucket); upload/download text round trip; `list_snapshots` returns exactly the
  folder prefixes (and `[]` for an empty bucket and for a missing bucket); `upload_snapshot` then `download_snapshot` round-trips only the
  part file.
- **cdc_lambda_glue_test (`glue`):** create a job named `cdc-test-<hex8>`, set `CDC_GLUE_JOB_NAME` to it, call
  `lambda_handler(S3EventFactory.build(...), None)` → `get_job_runs` shows one run with the two exact arguments and
  the returned id. Unknown job name → `ClientError` with code `EntityNotFoundException`.
- **cdc_job_s3_test (`spark`, `s3`, `buckets`, `tmp_path`):** upload the sample CSVs, `run_job` on the LOAD key →
  summary `rows=4`, snapshot `0001-LOAD00000001/` whose part file holds the 4 rows; then on the changes key →
  `RunSummary` equal to `CDC_SAMPLE_RUN` with the buckets substituted, the new snapshot equals
  `CDC_SAMPLE_SNAPSHOT_CSV`, and snapshot `0001-` is unchanged. A change file first (fresh final bucket) →
  `ValueError` and no snapshot. A change file with op `X` → `ValueError`, no new snapshot.
- **cdc_cli_subprocess_test (`moto`, `buckets`; ≤ 2 Spark starts):** env = `os.environ` + `MOTO_ENV` + the
  buckets. `dms` on the sample dump → exit 0, the two lines; `job` LOAD → exit 0, exact report; `job` changes →
  exit 0, exact report; `job` with a missing key → exit 1 and the message (no Spark). No `Traceback` on stderr.

## 8. Tooling and repo changes

### 8.1 Dependencies

`uv add --group aws boto3 "boto3-stubs[s3,glue]"` (stubs give `S3Client`/`GlueClient` types for mypy strict).
`[tool.uv] default-groups` gains `"aws"`. `.github/projects.json`: `"cdc": {"groups": ["spark", "aws"],
"depends_on": ["common"]}`, added with the first `cdc` unit tests. Until the first
`tests/integration/cdc_*_test.py` exists, `test_config_paths_exist_for_every_project` in
`tests/unit/scripts/select_projects_test.py` skips only its integration-glob assertion for `cdc`
(`if entry["project"] != "cdc":` around that one `assert`, with a one-line "temporary" comment); the change that
adds the first `cdc` integration test removes the condition. moto is **not** a Python dependency (it runs as a Docker image).

### 8.2 Docker Compose

Add to `docker-compose.test.yaml`:
```yaml
  moto:
    image: motoserver/moto:5.2.7
    ports:
      - "5000:5000"
    healthcheck:
      test: ["CMD", "curl", "-fs", "http://localhost:5000/moto-api/"]
      interval: 2s
      timeout: 3s
      retries: 15
```
State lives in memory: `down -v` (or the session fixture's reset) clears it. Port 5000 must be free.

### 8.3 CI

- `scripts/select_projects.py`: `SERVICE_GROUPS = frozenset({"postgres", "aws"})`; `_matrix_entry` replaces
  `"postgres": "postgres" in groups` with `"services": bool(SERVICE_GROUPS & set(groups))`.
- `.github/workflows/python-tests.yaml`: `Start services` / `Stop services` use `matrix.services`.
- No other CI change: compose starts both services for any project that needs one.

### 8.4 Other

- `data/cdc/Dump` exists locally (copied 2026-12-15, gitignored). Only the manual run uses it.
- No AWS keys anywhere except the moto placeholder `testing`.

## 9. Reference answers (`data/cdc/Dump`, checked with plain Python, 2026-12-15)

Full load: 101 rows (ids 0–100). Changes: `I=3 U=2 D=1`. After the change file: **103 rows**; ids 7 and 8 have
`full_name = ABC XYZ` (cities Phoenix, Denver unchanged), ids 130–132 are added, id 10 is gone. Expected outputs are
the two §3.5 examples and the two §3.5 `dms` lines. (Checked by the manual run in the README, not by tests.)

## 10. Docs to update

- `src/pyspark_aws_projects/cdc/README.md`: status implemented; the flow diagram; start compose; `.env`; the three
  commands of §5.11 with their expected output (§9); the merge rules (§3.3) and snapshots (§3.4) in short; what
  differs from the course (§1). **Optional: real AWS** (manual, costs money, untested): create the two buckets, a
  Glue job named `cdc-merge` with `MaxConcurrentRuns=1`, the Lambda from `lambda_function.py` (role: `glue:StartJobRun`
  + CloudWatch logs) with an S3 `ObjectCreated` trigger on the temp bucket, DMS (RDS MySQL with `binlog_format=ROW`,
  task "full load + ongoing replication" to the temp bucket); the Glue script cannot be this package as is
  (Spark 3.5 / Python 3.11, `awsglue.getResolvedOptions`); delete everything afterwards.
- `data/README.md`: "For `cdc`: copy `Dump` from `Code/07-Project (CDC)/` into `data/cdc/`."
- Root `README.md`: `cdc` implemented; integration tests need compose with both `postgres` and `moto`; the `aws` group.
