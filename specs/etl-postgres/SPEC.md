# etl-postgres: text → word count → Postgres via JDBC (course project 5)

## 1. Goal and scope

Port the course's "ETL" notebook (`Code/06-ETL/1-13 ETL.py`) to a tested command-line project:

- **Extract:** read a text file with `spark.read.text` (one row per line, column `value`).
- **Transform:** split every line into words and count each word (`split` + `explode` + `groupBy().count()`).
- **Load:** write the counts to a Postgres table over JDBC, then print a short summary with the top words.

Postgres runs in Docker (`docker-compose.test.yaml`) for local runs, tests and CI. AWS RDS is **not** used by any
code or test. Because the connection comes from env vars (§5.2), you can point the same CLI at an RDS endpoint by
hand (README, §10).

**Kept from the course:** the `text` source, `split`/`explode`/`groupBy().count()`, the JDBC writer
(`format("jdbc")` with `driver`, `url`, `dbtable`, `user`, `password`), a schema that exists before the run while
Spark creates the table, and case-sensitive words with punctuation kept inside them.

**Changed from the course:**
- **Save mode bug fixed:** the course passes `.option("mode", "append")`, which isn't the save mode. The real default
  `errorifexists` then fails on the second run (verified: `AnalysisException: Table or view 'etl.word_counts' already
  exists. SaveMode: ErrorIfExists.`). Here the mode comes from `--mode overwrite|append` (default `overwrite`) and is
  passed to `.mode(...)`.
- **`overwrite` keeps the table:** the writer always sets `truncate=true`, so `overwrite` empties and refills the
  table instead of dropping and recreating it (§3.2).
- **Real word splitting**, shared with `streaming`: split on `\s+` and drop empty tokens. The course's `split(" ")`
  counts one empty-string "word" on its own `WordData.txt` (2445 words, 362 distinct vs 2444 and 361 here, §9).
  The word-count code moves from `streaming` to `common/words.py` so both projects use one copy (§5.1).
- **No credentials in code or on the command line:** they come from `ETL_POSTGRES_*` env vars (§5.2).

**Non-goals:** AWS/RDS automation, boto3, Databricks, reading from Postgres in the CLI, upserts/merges, creating the
schema from the CLI, lower-casing or stripping punctuation, friendly messages for JDBC failures (they propagate,
§6), non-UTF-8 input, more than one input path.

## 2. Background: JDBC save modes (Spark 4.3, verified 2026-12-15)

| Mode | Table missing | Table exists |
|---|---|---|
| `errorifexists` (Spark's default; the course's effective mode) | create + insert | `AnalysisException` |
| `append` | create + insert | insert (a second run doubles every count) |
| `overwrite` without `truncate` | create + insert | **DROP** + create + insert (comments/grants/indexes lost) |
| `overwrite` + `truncate=true` (**this project**) | create + insert | `TRUNCATE` + insert (the table object survives) |

`truncate` is ignored by `append` (verified: two appends to a new table gave twice the rows).

## 3. Behavior

### 3.1 Input and words

UTF-8 text file. Verified on Spark 4.3, 2026-12-15:
- One row per line. CRLF endings are stripped. Blank lines are rows (they count in `lines_read`).
- Words are split on `\s+` (spaces, tabs). Empty tokens (a leading space or a blank line) are dropped.
- Case-sensitive and punctuation kept: `The` and `the` are two words.
- A missing path raises `AnalysisException [PATH_NOT_FOUND]` in Spark; the CLI checks first (§5.7).

### 3.2 The table Spark creates (verified)

`word text NOT NULL`, `count bigint NOT NULL`, in the order `word`, `count`. Spark's Postgres dialect quotes
`count`, so the name works. One row per distinct word. No primary key or index. With the counts DataFrame at 1
partition (AQE coalesces the small shuffle; verified `getNumPartitions() == 1` with default settings), Spark
opens one JDBC connection to write.

### 3.3 Summary

After a successful load the CLI prints the lines read, total and distinct words, the rows written (= distinct
words), the target table and mode, and the top `--top` words (default 10). Order: count descending, then word
ascending (Python string order, which equals Spark's for ASCII).

## 4. Architecture

Same shape as `streaming`/`employee_df`: pure functions hold conversion and formatting, and thin wrappers chain
Spark calls. Unit tests run the wrappers against `MagicMock`s with `sf` patched. Integration tests use real Spark
and the real compose Postgres.

```
docker-compose.test.yaml          Postgres for tests, CI and local runs (§8.2)
docker/postgres/initdb/01-schema.sql   CREATE SCHEMA etl
.env.example                      new: the ETL_POSTGRES_* variables (§5.2)
src/pyspark_aws_projects/
├── common/
│   └── words.py                  moved from streaming: constants, WordCount, count_words, to_word_counts (§5.1)
├── streaming/                    schema.py and rows.py deleted; imports point at common.words (§5.1)
└── etl_postgres/
    ├── __init__.py               (exists, keep empty)
    ├── README.md                 (exists, update, §10)
    ├── __main__.py               CLI: python -m pyspark_aws_projects.etl_postgres <path> [options]
    ├── settings.py               PostgresSettings, load_settings (pure)
    ├── models.py                 WordSummary
    ├── summary.py                to_summary (pure)
    ├── pipeline.py               Spark wrappers: read_lines, summarize, save_counts; JDBC constants
    └── report.py                 format_report
```

Dependency direction: `__main__` → `pipeline`, `report`, `settings`, `common.words`, `common.cli`,
`common.spark_session`. `pipeline` → `summary`, `settings`, `models`, `common.words`. `summary` → `models`,
`common.words`. `report` → `models`, `common.table`. `streaming.*` → `common.words`. Nothing imports `__main__`.

### 4.1 Hard rules for all Spark code

1. The rules of `specs/streaming/SPEC.md` §4.1 rule 1 still hold: no `first()`, `take()`, `head()`, `top()`,
   `takeOrdered()`, `isEmpty()`, `show()` or `toPandas()` in `src/` or tests (use `count()`, `collect()`,
   `limit(n).collect()`). `from pyspark.sql import functions as sf`. Columns named through constants. No `print()`.
   `DataFrame`, `SparkSession`, `Row` are imported under `if TYPE_CHECKING:` and used as string annotations.
2. The password never appears in logs, output, `repr` or exception text created by our code
   (`PostgresSettings.password` is `field(repr=False)`).
3. Sort order is fully determined (§3.3).
4. SQL in tests is built with `psycopg.sql.SQL`/`sql.Identifier`, never f-strings (ruff `S608`).

## 5. Modules, signatures and behavior

Signatures are exact. Code is fully typed (mypy strict also checks the tests). Docstrings are at most 3 lines.

### 5.1 `common/words.py` (moved from `streaming`, behavior unchanged)

Move, don't rewrite. The bodies are today's `streaming/schema.py`, `streaming/models.py:WordCount`,
`streaming/rows.py:to_word_counts` and `streaming/stream.py:count_words`.

```python
VALUE = "value"              # the text source's only column: one line
WORD = "word"
COUNT = "count"              # the column name groupBy().count() produces
WORD_SEPARATOR = r"\s+"      # regex for sf.split

@dataclass(frozen=True, slots=True)
class WordCount:
    word: str
    count: int

def count_words(lines: "DataFrame") -> "DataFrame"          # unchanged body
def to_word_counts(rows: "Sequence[Row]") -> list[WordCount]  # unchanged body
```

Consequences (all in Session 1 of the plan):
- Delete `streaming/schema.py` and `streaming/rows.py`. `streaming/models.py` keeps only `WordCountReport` and
  imports `WordCount` from `common.words`. `streaming/stream.py` drops its `count_words` and imports what it needs
  from `common.words`. `streaming/__main__.py` imports `count_words` from `common.words`.
- Tests move, none is lost: `tests/unit/pyspark_aws_projects/streaming/rows_test.py` →
  `tests/unit/pyspark_aws_projects/common/words_test.py`. The `count_words` test leaves `stream_test.py` for the
  same file (it patches `words.sf`). `tests/integration/streaming_schema_spark_test.py` →
  `tests/integration/common_words_spark_test.py` (uses the plain `spark` fixture; the split result doesn't depend on
  shuffle partitions). `tests/shared/factories/streaming.py` → `tests/shared/factories/words.py` (same
  `WordCountFactory`). Every import of the old paths is updated. `common_words_spark_test.py` also gains one
  `count_words` → `to_word_counts` case over real Spark (the two sample files give `STREAMING_SAMPLE_COUNTS`), because
  CI measures `common`'s integration coverage with `common_*` tests only.
- Unit fixtures: `frame` exists in three conftests (als, employee, streaming) and `spark_mock` in one. Move one
  `frame` (`mocker.MagicMock(name="frame")`) and `spark_mock` (`mocker.MagicMock(name="spark")`) to a new
  `tests/unit/pyspark_aws_projects/conftest.py` and delete the copies. The `functions` fixtures stay per module
  (each patches a different module's `sf`); `common` gets one in a new `tests/unit/pyspark_aws_projects/common/
  conftest.py` patching `words.sf`.

### 5.2 `etl_postgres/settings.py` (pure)

```python
URL_ENV = "ETL_POSTGRES_URL"
USER_ENV = "ETL_POSTGRES_USER"
PASSWORD_ENV = "ETL_POSTGRES_PASSWORD"
TABLE_ENV = "ETL_POSTGRES_TABLE"
DEFAULT_URL = "jdbc:postgresql://localhost:5432/etl"
DEFAULT_USER = "etl"
DEFAULT_TABLE = "etl.word_counts"

@dataclass(frozen=True, slots=True)
class PostgresSettings:
    url: str
    user: str
    password: str = field(repr=False)
    table: str

def load_settings(environ: Mapping[str, str]) -> PostgresSettings
    # url/user/table: environ.get(NAME) or DEFAULT (an empty value counts as unset)
    # password: required; missing or "" -> raise ValueError(f"{PASSWORD_ENV} is not set")  (noqa: TRY003)
```

`.env.example` (new, repo root; comment lines above each variable, no inline comments):

```
# etl_postgres: JDBC URL of the target database (default matches docker-compose.test.yaml)
ETL_POSTGRES_URL=jdbc:postgresql://localhost:5432/etl
# etl_postgres: database user (default: etl)
ETL_POSTGRES_USER=etl
# etl_postgres: database password, required (no default; the compose password is etl)
ETL_POSTGRES_PASSWORD=etl
# etl_postgres: target table as schema.table; the schema must exist (default: etl.word_counts)
ETL_POSTGRES_TABLE=etl.word_counts
```

Usage: `cp .env.example .env` (`.env` is gitignored), then `uv run --env-file .env python -m ...` (verified: uv
loads it).

### 5.3 `etl_postgres/models.py`

```python
@dataclass(frozen=True, slots=True)
class WordSummary:
    lines_read: int
    total_words: int
    distinct_words: int          # = rows written to the table
    top: list[WordCount]         # §3.3 order, at most --top items
```

### 5.4 `etl_postgres/summary.py` (pure; `Row` only for typing)

```python
TOTAL = "total"          # alias of sum(count) in summarize's aggregate
DISTINCT = "distinct"    # alias of count(*) in summarize's aggregate

def to_summary(lines_read: int, totals: "Row", top_rows: "Sequence[Row]") -> WordSummary
    # WordSummary(lines_read, totals[TOTAL] or 0, totals[DISTINCT], to_word_counts(top_rows))
```

`sum` over zero rows is `None` (verified: `Row(total=None, distinct=0)`), hence `or 0`.

### 5.5 `etl_postgres/pipeline.py`

```python
JDBC_DRIVER = "org.postgresql.Driver"
JDBC_PACKAGE = "org.postgresql:postgresql:42.7.15"     # latest on Maven Central, 2026-12-15
SPARK_CONFIG = {"spark.jars.packages": JDBC_PACKAGE}
SAVE_MODES = ("overwrite", "append")
DEFAULT_TOP = 10

def read_lines(spark: "SparkSession", path: str) -> "DataFrame"
    # spark.read.text(path)
def summarize(lines: "DataFrame", counts: "DataFrame", top: int) -> WordSummary
    """Count lines and words and pick the top words; runs three small Spark jobs."""
    # totals = counts.agg(sf.sum(COUNT).alias(TOTAL), sf.count(sf.lit(1)).alias(DISTINCT)).collect()[0]
    # top_rows = counts.orderBy(sf.col(COUNT).desc(), sf.col(WORD).asc()).limit(top).collect()
    # return to_summary(lines.count(), totals, top_rows)
def save_counts(counts: "DataFrame", settings: PostgresSettings, mode: str) -> None
    """Write the counts to the settings' table over JDBC (§2)."""
    # (counts.write.format("jdbc")
    #     .option("driver", JDBC_DRIVER).option("url", settings.url).option("dbtable", settings.table)
    #     .option("user", settings.user).option("password", settings.password)
    #     .option("truncate", "true").mode(mode).save())
```

**Notes (verified on Spark 4.3 + Postgres 18 + JDBC 42.7.15, 2026-12-15):**
- `spark.jars.packages` must be set **before** the JVM starts. The first run downloads the jar (and
  `checker-qual`) into `~/.ivy2.5.2`. Later runs reuse it. Session start with the cached jar took about 11 s
  locally.
- On Windows the JVM prints `ERROR ShutdownHookManager: Exception while deleting Spark temp dir ...
  postgresql-42.7.15.jar` to stderr at exit. It's harmless (Windows file locking) and the exit code is 0. Tests must
  not assert an empty stderr.
- No `numPartitions`/`batchsize` options: the data is small (§3.2).

### 5.6 `etl_postgres/report.py`

```python
def format_report(summary: WordSummary, table: str, mode: str) -> str
```

Lines, each ending in `\n`, no trailing whitespace:
1. `Lines read: <lines_read>`
2. `Words: <total_words> (<distinct_words> distinct)`
3. `Wrote <distinct_words> rows to <table> (mode: <mode>)`
4. a blank line
5. `Top words:`
6. `common.table.format_table(("Word", "Count"), rows, left_aligned=1)` with rows `(word, str(count))` in
   `summary.top` order. An empty `top` gives `(none)`.

### 5.7 `etl_postgres/__main__.py`

```python
APP_NAME = "etl-postgres"

def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace
    # argparse (prog=APP_NAME):
    #   positional "path"   (help: text file to count, e.g. data/etl_postgres/WordData.txt)
    #   --mode {overwrite,append}  (choices=SAVE_MODES, default "overwrite";
    #                               help: overwrite empties the table first; append adds rows)
    #   --top N             (type positive_int, default DEFAULT_TOP; help: how many top words to print)
def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int
    # args = _parse_args(argv)
    # if not Path(args.path).is_file(): stderr "error: input file not found: {path}\n"; return 1
    # try: settings = load_settings(os.environ if environ is None else environ)
    # except ValueError as exc: stderr f"error: {exc}\n"; return 1      (no Spark started in both cases)
    # spark = create_spark_session(APP_NAME, config=SPARK_CONFIG)
    # try:
    #     lines = read_lines(spark, args.path)
    #     counts = count_words(lines)
    #     save_counts(counts, settings, args.mode)
    #     sys.stdout.write(format_report(summarize(lines, counts, args.top), settings.table, args.mode))
    # finally: spark.stop()
    # return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

Load first, then summarize: the report is printed only after a successful write. Usage:
`uv run --env-file .env python -m pyspark_aws_projects.etl_postgres data/etl_postgres/WordData.txt
[--mode append] [--top 5]`.

## 6. Error contract and edge cases (verified 2026-12-15 unless marked)

| Input | Behavior |
|---|---|
| Path missing, or a folder (CLI) | stderr `error: input file not found: <path>`, exit 1, Spark not started |
| `ETL_POSTGRES_PASSWORD` unset or empty | stderr `error: ETL_POSTGRES_PASSWORD is not set`, exit 1, Spark not started |
| Other `ETL_POSTGRES_*` unset or empty | the §5.2 default |
| `--mode x`, `--top 0`, `--top x`, no path | argparse usage error, exit 2 |
| Empty file | `Lines read: 0`, `Words: 0 (0 distinct)`, `Wrote 0 rows`, `(none)`; the table exists and is empty (overwrite) |
| Blank lines only | `lines_read` > 0, the rest as for an empty file |
| CRLF, tabs, double spaces | split correctly; empty tokens dropped |
| `--mode overwrite` on an existing table | truncated and refilled; the table object (e.g. its comment) survives |
| `--mode append` twice | every count appears twice (2 rows per word); documented, not prevented |
| Wrong password | `py4j.protocol.Py4JJavaError` propagates after `spark.stop()`; root cause `PSQLException: FATAL: password authentication failed for user "etl"` |
| Schema missing | `Py4JJavaError`, root `PSQLException: ERROR: schema "nosuch" does not exist` |
| Database missing | `Py4JJavaError`, root `PSQLException: FATAL: database "nodb" does not exist` |
| Postgres down | `Py4JJavaError`, root `java.net.ConnectException: Connection refused` |
| Windows without `HADOOP_HOME` | **not verified**. Nothing writes local files, so it probably works; not tested |

`str(Py4JJavaError)` contains the Java stack trace including `PSQLException` and the message (verified), so tests
can match on `str(exc)`.

## 7. Testing

### 7.1 Layout

```
tests/
├── shared/
│   ├── constants.py                          + ETL_SAMPLE_TEXT, ETL_SAMPLE_SUMMARY, ETL_REFERENCE_SUMMARY (§7.4)
│   └── factories/
│       ├── words.py                          WordCountFactory (moved from streaming.py, §5.1)
│       └── etl_postgres.py                   WordSummaryFactory, PostgresSettingsFactory
├── unit/pyspark_aws_projects/
│   ├── conftest.py                           new: shared `frame`, `spark_mock` (§5.1)
│   ├── common/conftest.py                    new: `functions` patching words.sf
│   ├── common/words_test.py                  moved rows_test + count_words test
│   ├── streaming/...                         imports updated, nothing else
│   └── etl_postgres/                         (delete .gitkeep)
│       ├── conftest.py                       `functions` (patches pipeline.sf), `cli_mocks`
│       ├── settings_test.py
│       ├── summary_test.py
│       ├── report_test.py
│       ├── pipeline_test.py
│       └── main_test.py
├── unit/scripts/select_projects_test.py      + the `postgres` matrix flag (§8.3)
└── integration/
    ├── conftest.py                           `spark` gets SPARK_CONFIG; + `postgres`, `pg_settings`, `text_file`
    ├── common_words_spark_test.py            moved from streaming_schema_spark_test.py
    ├── etl_postgres_settings_postgres_test.py  default settings ↔ the compose Postgres
    ├── etl_postgres_pipeline_spark_test.py     read_lines + count_words + summarize ↔ Spark
    ├── etl_postgres_load_postgres_test.py      save_counts ↔ Postgres
    ├── etl_postgres_reference_data_test.py     whole pipeline ↔ data/etl_postgres/WordData.txt (skips if absent)
    └── etl_postgres_cli_subprocess_test.py     CLI ↔ Python subprocess
```

`models.py` has no logic and no test file.

### 7.2 Test helpers (exact)

**`tests/shared/factories/etl_postgres.py`**, in the style of `tests/shared/factories/employee.py`:

```python
_SUMMARY = WordSummary(lines_read=4, total_words=6, distinct_words=4,
                       top=[WordCount("cat", 2), WordCount("the", 2), WordCount("The", 1)])
_SETTINGS = PostgresSettings(url=DEFAULT_URL, user=DEFAULT_USER, password="secret", table=DEFAULT_TABLE)  # noqa: S106

class WordSummaryFactory:
    @staticmethod
    def build(**overrides: Any) -> WordSummary        # replace(_SUMMARY, **overrides)
class PostgresSettingsFactory:
    @staticmethod
    def build(**overrides: Any) -> PostgresSettings   # replace(_SETTINGS, **overrides)
```

(Build `_SUMMARY.top` with `WordCountFactory.build`.)

**`tests/unit/pyspark_aws_projects/etl_postgres/conftest.py`**

```python
@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock     # mocker.patch.object(pipeline, "sf")
@pytest.fixture
def cli_mocks(mocker: MockerFixture) -> SimpleNamespace
    # patch in the __main__ module: create_spark_session, read_lines, count_words, save_counts, summarize;
    # summarize returns ETL_SAMPLE_SUMMARY
```

**`tests/integration/conftest.py`** (changes):

```python
# spark fixture: config gets **SPARK_CONFIG from etl_postgres.pipeline (one JVM serves every project, and the
# driver jar must be there from the start). Every integration run therefore resolves the jar from Maven/ivy cache.

COMPOSE_PASSWORD = "etl"  # noqa: S105   (matches docker-compose.test.yaml)
POSTGRES_CONNINFO = "host=localhost port=5432 dbname=etl user=etl password=etl"

@pytest.fixture(scope="session")
def postgres() -> Iterator[psycopg.Connection[tuple[Any, ...]]]:
    """An autocommit connection to the compose Postgres; fails (never skips) when it isn't running."""
    # try psycopg.connect(POSTGRES_CONNINFO, autocommit=True, connect_timeout=5)
    # except psycopg.OperationalError: pytest.fail("Postgres is not reachable at localhost:5432. Start it with: "
    #     "docker compose -f docker-compose.test.yaml up -d --wait", pytrace=False)
    # yield it; close

@pytest.fixture
def pg_settings(postgres) -> Iterator[PostgresSettings]:
    """Settings for a fresh table etl.test_<8 hex chars>; the table is dropped afterwards."""
    # name = f"test_{uuid.uuid4().hex[:8]}"
    # yield load_settings({PASSWORD_ENV: COMPOSE_PASSWORD, TABLE_ENV: f"etl.{name}"})
    # postgres.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier("etl", name)))

@pytest.fixture
def text_file(tmp_path: Path) -> Callable[[bytes], Path]:
    """Write bytes to tmp_path/"input.txt" and return the path."""
```

A small helper `_table_rows(postgres, settings) -> list[tuple[str, int]]` (word, count ordered by count desc, word
asc) is fine **inside** the load test file if only that file uses it. If two files need it, make it a conftest
fixture.

### 7.3 What each test file must cover

- **words_test** (common): the moved `to_word_counts` cases and the moved `count_words` case, unchanged apart from
  imports and the patched module.
- **settings_test**: empty mapping except the password → all defaults (`PostgresSettingsFactory.build` with the same
  password equals the result). Each of URL/USER/TABLE set → used. Each set to `""` → default. Password missing and
  password `""` → `ValueError` with exactly `ETL_POSTGRES_PASSWORD is not set`. `repr(settings)` doesn't contain the
  password. **`.env.example` in sync:** parse the repo's `.env.example` (`NAME=value` lines, `#` lines skipped) and
  assert its names are exactly `{URL_ENV, USER_ENV, PASSWORD_ENV, TABLE_ENV}` and that the URL/USER/TABLE values
  equal the defaults.
- **summary_test**: `to_summary(4, Row(total=6, distinct=4), rows)` gives `ETL_SAMPLE_SUMMARY` with the rows from
  `WordCountFactory.build_row` in shuffled order (sorted in the result). `Row(total=None, distinct=0)` and `[]` →
  `WordSummary(0, 0, 0, [])` (with `lines_read=0`; also `lines_read=2` stays 2).
- **report_test**: `format_report(ETL_SAMPLE_SUMMARY, "etl.word_counts", "overwrite")` equals §7.4 exactly. Empty
  summary with `"append"` equals the §7.4 empty string. No line has trailing whitespace, and the text ends with one
  `\n`.
- **pipeline_test**:
  - `read_lines` returns `spark.read.text(path)`.
  - `summarize`: calls `sf.sum(COUNT)` aliased `TOTAL`, `sf.count(sf.lit(1))` aliased `DISTINCT`,
    `counts.agg(...)`, `.collect()[0]`. Orders by `sf.col(COUNT).desc()`, `sf.col(WORD).asc()`, `limit(top)` with
    the given `top` (use 3), `.collect()`. `lines.count()`. The mocks return `Row(total=6, distinct=4)`, sample
    rows and `4` → the result equals `ETL_SAMPLE_SUMMARY`.
  - `save_counts`: assert each link of the writer chain with plain values: `format("jdbc")`, the five `option`
    calls with the settings from `PostgresSettingsFactory.build()`, `option("truncate", "true")`, `mode(mode)` for
    both `"overwrite"` and `"append"` (parametrize), `save()` called once with no arguments.
- **main_test** (`cli_mocks`; input file in `tmp_path`; pass `environ={PASSWORD_ENV: "pw"}` unless the case is
  about env): prints `format_report(ETL_SAMPLE_SUMMARY, DEFAULT_TABLE, "overwrite")`, returns 0, passes
  `SPARK_CONFIG`, calls `save_counts(counts, settings, "overwrite")` **before** `summarize` (check the order with a
  shared `mocker.Mock()` parent or `call_args_list` on a manager), `summarize(lines, counts, DEFAULT_TOP)`, stops
  Spark. `--mode append --top 3` reach `save_counts`/`summarize` and the report. `ETL_POSTGRES_TABLE` in `environ`
  reaches `save_counts` and the report. When `save_counts` or `summarize` raises, `stop()` is still called and the
  error propagates, and nothing is printed for a failed `save_counts`. Missing file and a folder path → exit 1 and
  the message names the path, no Spark. No password and `""` → exit 1, `error: ETL_POSTGRES_PASSWORD is not set`,
  no Spark. `--mode x`, `--top 0`, `--top x` and no args → `SystemExit` code 2. Default `environ` is `os.environ`
  (patch `os.environ` via `mocker.patch.dict`). Default `argv` is `sys.argv`.
- **select_projects_test**: the existing exact-dict assertion gains `"postgres": False` (a requirement change, said
  in the commit body). A config entry with groups `["spark", "postgres"]` gives `"postgres": True` and
  `--group spark --group postgres`.
- **etl_postgres_settings_postgres_test** (`postgres`): `load_settings({PASSWORD_ENV: COMPOSE_PASSWORD})` defaults
  point at the compose database: the schema part of `DEFAULT_TABLE` exists (`information_schema.schemata`), and
  `DEFAULT_URL` ends with `/` + the connected database name (`current_database()`).
- **etl_postgres_pipeline_spark_test** (`spark`, `text_file`): `summarize(lines, count_words(lines), 3)` on
  `ETL_SAMPLE_TEXT` equals `ETL_SAMPLE_SUMMARY`. Empty file (`b""`) → `WordSummary(0, 0, 0, [])`. Blank lines only
  (`b"\n\n"`) → `WordSummary(2, 0, 0, [])`. `top` larger than distinct (10) → all 4 sample words.
- **etl_postgres_load_postgres_test** (`spark`, `postgres`, `pg_settings`, `text_file`):
  - Overwrite into a new table → rows `[("cat", 2), ("the", 2), ("The", 1), ("dog", 1)]`, and the columns from
    `information_schema.columns` are `[("word", "text", "NO"), ("count", "bigint", "NO")]`.
  - Overwrite keeps the table: `COMMENT ON TABLE ... IS 'marker'`, overwrite again → same rows and
    `obj_description(...)` is still `'marker'`.
  - Append twice to a new table → 8 rows, `sum(count) == 12`.
  - Empty counts with overwrite on a filled table → 0 rows.
  - Wrong password (`replace(pg_settings, password="wrong")`) → `Py4JJavaError` whose text contains
    `password authentication failed`. Missing schema (`table="nosuch.t"`) → text contains
    `schema "nosuch" does not exist`.
- **etl_postgres_reference_data_test** (`spark`, `pg_settings`, `postgres`): skips unless
  `data/etl_postgres/WordData.txt` exists (the existing data-file convention; Postgres itself is never skipped).
  `save_counts` with overwrite, then `summarize(..., DEFAULT_TOP)` equals `ETL_REFERENCE_SUMMARY`, and the table
  holds 361 rows with `sum(count) == 2444`.
- **etl_postgres_cli_subprocess_test** (`postgres`, `pg_settings`; each Spark start costs 10–15 s, so start Spark at
  most twice): env = `os.environ` + the four `ETL_POSTGRES_*` values of `pg_settings`. The sample file → exit 0,
  stdout equals `format_report(WordSummaryFactory.build(top=[cat 2, the 2, The 1, dog 1]), pg_settings.table,
  "overwrite")` (default `--top 10` shows all 4 words), no `Traceback` in stderr, and the table has the 4 rows.
  Then `--mode append --top 1` on the same table → exit 0, stdout equals
  `format_report(WordSummaryFactory.build(top=[cat 2]), pg_settings.table, "append")`, and the table has 8 rows.
  No password in env (remove `ETL_POSTGRES_PASSWORD`) → exit 1 and the stderr message (no Spark start). Missing
  file → exit 1 (no Spark start).

### 7.4 Sample sets

**Sample text** (`ETL_SAMPLE_TEXT: bytes`; the literal bytes are what's tested): `b"the cat  the\r\nThe\tdog\n\ncat\n"`.
Verified result (Spark 4.3, 2026-12-15): 4 lines, counts `cat 2, the 2, The 1, dog 1` (6 words, 4 distinct).

**`ETL_SAMPLE_SUMMARY`** = `WordSummaryFactory.build()` (= `WordSummary(4, 6, 4, [cat 2, the 2, The 1])`, the top 3).
`format_report(ETL_SAMPLE_SUMMARY, "etl.word_counts", "overwrite")` (rendered with `common.table.format_table`,
2026-12-15):

```
Lines read: 4
Words: 6 (4 distinct)
Wrote 4 rows to etl.word_counts (mode: overwrite)

Top words:
Word  Count
cat       2
the       2
The       1
```

Empty summary `WordSummaryFactory.build(lines_read=0, total_words=0, distinct_words=0, top=[])` with `"append"`:

```
Lines read: 0
Words: 0 (0 distinct)
Wrote 0 rows to etl.word_counts (mode: append)

Top words:
(none)
```

**`ETL_REFERENCE_SUMMARY`** = `WordSummary(197, 2444, 361, <the §9 top 10>)`, built with the factories.

## 8. Tooling and repo changes

### 8.1 Dependencies

`uv add --group postgres "psycopg[binary]>=3.3"` (3.3.10 current; used only by tests). `.github/projects.json`:
`"etl_postgres": {"groups": ["spark", "postgres"], "depends_on": ["common"]}`. `[tool.uv] default-groups` gains
`"postgres"`, so a plain `uv sync` installs it locally. The JDBC jar is **not** a Python dependency: Spark
downloads it (§5.5).

### 8.2 Docker Compose

`docker-compose.test.yaml` (repo root), verified 2026-12-15 (healthy after about 20 s on first pull):

```yaml
services:
  postgres:
    image: postgres:18-alpine
    environment:
      POSTGRES_USER: etl
      POSTGRES_PASSWORD: etl
      POSTGRES_DB: etl
    ports:
      - "5432:5432"
    volumes:
      - ./docker/postgres/initdb:/docker-entrypoint-initdb.d:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -h 127.0.0.1 -U etl -d etl"]
      interval: 2s
      timeout: 3s
      retries: 15
```

`-h 127.0.0.1` matters: during first-start init the image runs a temporary server on the Unix socket only, so a
socket check would report "healthy" before the init script ran. `docker/postgres/initdb/01-schema.sql`:
`CREATE SCHEMA IF NOT EXISTS etl;`. No volume for data: `down -v` gives a clean database.

Local use: `docker compose -f docker-compose.test.yaml up -d --wait` before integration tests or the CLI;
`docker compose -f docker-compose.test.yaml down -v` afterwards. Port 5432 must be free.

### 8.3 CI

- `scripts/select_projects.py` `_matrix_entry` gains `"postgres": "postgres" in groups` (next to `java`).
- `.github/workflows/python-tests.yaml` integration job: replace the commented service steps with
  `Start services` (`docker compose -f docker-compose.test.yaml up -d --wait`) and `Stop services` (`if: always()`,
  `down -v`), both with `if: ${{ matrix.postgres }}` (stop: `if: ${{ always() && matrix.postgres }}`). Drop the
  docker-cache step and the "No external services yet" comment.
- `.github/projects.json` `shared` gains `"docker-compose.test.yaml"`, `"docker/"` and `".env.example"`.
- Every project's integration job now resolves the JDBC jar at Spark start (the shared `spark` fixture, §7.2):
  about 1.4 MB from Maven Central per job. A `Cache Spark packages` step (`actions/cache`, only when `matrix.java`)
  keeps `~/.ivy2.5.2` between runs, keyed on the `pipeline.py` files that name packages, so a Maven Central
  outage doesn't break the jobs (one did, on PR #5).

### 8.4 Other

- `.gitignore` already has `.env`. `data/` is ignored.
- No AWS credentials anywhere. The `detect-aws-credentials` hook stays green.
- **Quiet Spark logs:** `common/spark_session.py` passes `common/log4j2.properties` to the driver JVM
  (`spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=<file URI>` in `QUIET_CONFIG`). The file keeps the root
  logger at `warn`, so Spark skips its "default log4j profile" and "Setting default log level" notices (the session
  still lowers the level to `ERROR`), and turns `org.apache.spark.util.ShutdownHookManager` off. On Windows that
  logger prints a harmless error at exit because the JVM still holds the JDBC jar. Spark's Ivy report for
  `spark.jars.packages` and the JVM's `Using incubator modules` warning have no switch and stay on stderr. Tests:
  `spark_session_test` checks the option and the file, and `etl_postgres_cli_subprocess_test` checks that none of
  the three notices reaches stderr.

## 9. Reference answers (`Code/06-ETL/WordData.txt`)

197 lines of sentences, ASCII, LF endings, no trailing newline, no tabs, 12,720 bytes. Counted with plain Python and
confirmed with Spark, 2026-12-15: **2444 words, 361 distinct** (348 if case-folded, not used). Top 10 (§3.3 order;
`that` also has 28 but sorts after `and`):

| Word | to | a | the | was | he | is | it | The | He | and |
|---|---|---|---|---|---|---|---|---|---|---|
| Count | 88 | 76 | 76 | 44 | 40 | 40 | 36 | 32 | 28 | 28 |

Expected CLI output with the defaults:

```
Lines read: 197
Words: 2444 (361 distinct)
Wrote 361 rows to etl.word_counts (mode: overwrite)

Top words:
Word  Count
to       88
a        76
the      76
was      44
he       40
is       40
it       36
The      32
He       28
and      28
```

## 10. Docs to update

- `src/pyspark_aws_projects/etl_postgres/README.md`: Status → implemented. Start Postgres, `.env`, the run command,
  `--mode`/`--top`, the §2 save-mode table in short, a pointer to this spec. **Optional: AWS RDS** (manual, costs
  money, not tested): create a Postgres RDS instance (publicly accessible, inbound TCP 5432 from your IP), run
  `CREATE SCHEMA etl;`, set `ETL_POSTGRES_URL=jdbc:postgresql://<endpoint>:5432/<db>` plus user/password in `.env`,
  run the same command, and delete the instance afterwards.
- `data/README.md`: "For `etl_postgres`: copy `WordData.txt` from `Code/06-ETL/` into `data/etl_postgres/` (a
  different file from the streaming one)."
- Root `README.md`: `etl_postgres` implemented; integration tests need Docker and
  `docker compose -f docker-compose.test.yaml up -d --wait` first (Postgres tests fail, never skip, without it);
  the first integration run downloads the JDBC jar; the `postgres` group; `.env.example`.
- `src/pyspark_aws_projects/streaming/README.md`: only if it names the moved modules (`schema.py`/`rows.py`).
