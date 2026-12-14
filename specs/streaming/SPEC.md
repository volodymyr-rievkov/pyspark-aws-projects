# streaming: Structured Streaming word count (course project 4)

## 1. Goal and scope

Port the course's "Spark Streaming DF" notebook to a tested command-line project. It watches a folder of text
files with **Structured Streaming** (`readStream.text`), splits every line into words, and keeps a running count
per word (`groupBy().count()`, `complete` output mode). It has two run modes:

- **once** (default): read every file that is in the folder now (`trigger(availableNow=True)`), print a sorted
  report table, exit. This is the tested core.
- **watch** (`--watch`): keep watching the folder every second and print the whole count table to the console after
  each micro-batch (Spark's `console` sink), like the course's `display(word)`. You drop files into the folder and
  see the counts grow. It stops after `--timeout SECONDS`, or runs until the process is killed.

`--checkpoint DIR` makes the counts and the list of files already read survive between runs (§3.3).

**Kept from the course:** the `text` source (one row per line, column `value`), `groupBy` + `count`, `complete`
output mode, the console sink for the live view, case-sensitive words, punctuation kept inside words.

**Changed from the course:**
- **Real word count:** the course groups whole lines (`groupBy("value")`), which only works because `WordData.txt`
  has one word per line. Here each line is split on whitespace (`\s+`) and empty tokens are dropped. On `WordData.txt`
  both give the same answer (§9).
- **Deterministic once mode** with the `memory` sink, so the result can be tested and printed as a sorted table.
- **Explicit shuffle partitions:** `spark.sql.shuffle.partitions = 1` (§5.5).

**Non-goals:** DStreams (§2), writing the counts to files or a database (the file sink only supports `append`, and
a running count rewrites old rows; writing to a DB is project 5), windows and watermarks, Kafka/socket sources,
AWS, Databricks, lower-casing or stripping punctuation, handling Ctrl+C specially, non-UTF-8 input.

## 2. Background: DStreams vs Structured Streaming

The course shows two APIs. Only Structured Streaming is built here.

| | DStreams (`2-6 Spark Streaming RDD.py`) | Structured Streaming (`7-9 Spark Streaming DF.py`, this project) |
|---|---|---|
| Entry point | `StreamingContext(sc, 1)` (1 s batches) | `spark.readStream` |
| Data model | a sequence of RDDs, one per batch | an unbounded table that keeps growing |
| Code | RDD functions: `map`, `reduceByKey`, `pprint` | DataFrame functions: `groupBy`, `count`, `writeStream` |
| Counts | per batch by default (running totals need `updateStateByKey`) | running totals (state) built in |
| Restart safety | manual | checkpoints (§3.3) |
| Status | deprecated (still importable in Spark 4.3, verified) | the recommended API |

Both work in **micro-batches**: Spark looks for new data at an interval and processes what arrived as a small batch.

## 3. Behavior

### 3.1 Input

A folder of UTF-8 text files. Verified on Spark 4.3, 2026-12-14:
- Each line of each file is one row. CRLF endings are stripped (`"Apple.\r\n"` gives `Apple.`). Blank lines are rows.
- Files whose names start with `_` or `.` are ignored, and so are subfolders.
- Words are split on `\s+` (spaces, tabs). A leading space gives an empty first token (`"  Mic"` → `["", "Mic"]`),
  so empty tokens are filtered out.
- Words are case-sensitive and keep punctuation: `Mic`, `mic` and `Mic.` are three words.

### 3.2 Output modes

The query uses `complete` mode: after each batch, the sink gets the **whole** count table. `append` is rejected for
an aggregation without a watermark (verified: `AnalysisException [STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION]`).

### 3.3 Checkpoints

A streaming query remembers which files it has read and the running totals ("state"). Without `--checkpoint`,
Spark keeps both in a temporary folder that is deleted on exit, so every run starts from zero and reads every file.
With `--checkpoint DIR`, both are saved in `DIR` (Spark creates it). Verified behavior with the same checkpoint:

| Run | Folder | Lines read | Memory sink result |
|---|---|---|---|
| 1 | `a.txt`, `b.txt` | 5 | the full counts |
| 2 | no new files | 0 | **empty**: no batch runs, so the sink gets nothing |
| 3 | `d.txt` added (`Mic`) | 1 | the full running totals (`Mic` 3 → 4) |

Run 2 is why the report prints `No new lines: nothing to count.` when no lines were read (§5.6), not an empty
table. The checkpoint also fixes the number of shuffle partitions for later runs. Using one checkpoint for a
different folder isn't supported.

## 4. Architecture

The same shape as `employee_df` and `als_recommender`: pure functions hold the conversion and formatting, and thin
wrappers only chain DataFrame/streaming calls. Unit tests run the wrappers against `MagicMock`s with `sf` patched.
Integration tests prove the semantics on real Spark.

```
src/pyspark_aws_projects/
├── common/
│   └── cli.py             positive_int() (moved from als_recommender/__main__.py, §5.7)
└── streaming/
    ├── __init__.py        (exists, keep empty)
    ├── README.md          (exists, update, §10)
    ├── __main__.py        CLI: python -m pyspark_aws_projects.streaming <folder> [options]
    ├── schema.py          column names and the word separator
    ├── models.py          WordCount, WordCountReport
    ├── rows.py            Rows -> sorted WordCounts (pure, no session)
    ├── stream.py          streaming wrappers: read_lines, count_words, count_once, watch
    └── report.py          format_report()
```

Dependency direction: `__main__` → `stream`, `report`, `common.cli`, `common.spark_session`. `stream` → `schema`,
`rows`, `models`. `rows` → `schema`, `models`. `report` → `models`, `common.table`. Nothing imports `__main__`.
`als_recommender.__main__` → `common.cli` (§5.7).

### 4.1 Hard rules for all Spark code

1. The rules of `specs/employee-df/SPEC.md` §4.1 still hold: no `first()`, `take()`, `head()`, `top()`,
   `takeOrdered()`, `isEmpty()`, `show()` or `toPandas()` in `src/` or tests (use `count()` and `collect()`).
   `from pyspark.sql import functions as sf`. Columns are named through the `schema.py` constants. No `print()`.
   `DataFrame`, `SparkSession`, `DataStreamWriter` and `Row` are imported under `if TYPE_CHECKING:` and used as
   string annotations.
2. Only public streaming APIs: `writeStream`, `outputMode`, `option`, `format`, `queryName`, `trigger`, `start`,
   `awaitTermination`, `stop`, `recentProgress`, `spark.table`, `spark.catalog.dropTempView`.
3. Sort order is fully determined: count descending, then word ascending (Python string order, which equals
   Spark's for ASCII).
4. Every query a function starts is ended inside that function (`availableNow` finishes by itself; `watch` calls
   `stop()` in a `finally`).

## 5. Modules, signatures and behavior

Signatures are exact. Code is fully typed (mypy strict also checks the tests). Docstrings are at most 3 lines.

### 5.1 `schema.py`

```python
VALUE = "value"              # the text source's only column: one line
WORD = "word"
COUNT = "count"              # the column name groupBy().count() produces
WORD_SEPARATOR = r"\s+"      # regex for sf.split
```

### 5.2 `models.py`

```python
@dataclass(frozen=True, slots=True)
class WordCount:
    word: str
    count: int


@dataclass(frozen=True, slots=True)
class WordCountReport:
    lines_read: int              # lines read by this run (0 when nothing new arrived)
    counts: list[WordCount]      # §4.1 rule 3 order; running totals when a checkpoint is used
```

### 5.3 `rows.py` (pure; `Row` only for typing)

```python
def to_word_counts(rows: Sequence[Row]) -> list[WordCount]
    # [WordCount(row[WORD], row[COUNT]) for row in rows], sorted by (-count, word)
```

### 5.4 `stream.py`

```python
MEMORY_TABLE = "word_counts"     # memory sink query name, dropped after each once run
OUTPUT_MODE = "complete"
WATCH_TRIGGER = "1 second"
SPARK_CONFIG = {"spark.sql.shuffle.partitions": "1"}

def read_lines(spark: "SparkSession", folder: str) -> "DataFrame"
    # spark.readStream.text(folder)
def count_words(lines: "DataFrame") -> "DataFrame"
    # lines.select(sf.explode(sf.split(sf.col(VALUE), WORD_SEPARATOR)).alias(WORD))
    #   .filter(sf.col(WORD) != "")
    #   .groupBy(WORD).count()
def count_once(spark: "SparkSession", counts: "DataFrame", checkpoint: str | None) -> WordCountReport
    """Count everything in the folder now (or new since the checkpoint), then stop."""
    # query = (_complete_writer(counts, checkpoint).format("memory").queryName(MEMORY_TABLE)
    #          .trigger(availableNow=True).start())
    # query.awaitTermination()
    # try: rows = spark.table(MEMORY_TABLE).collect()
    # finally: spark.catalog.dropTempView(MEMORY_TABLE)
    # return WordCountReport(lines_read=sum(p.numInputRows for p in query.recentProgress),
    #                        counts=to_word_counts(rows))
def watch(counts: "DataFrame", checkpoint: str | None, timeout: int | None) -> None
    """Print the sorted counts to the console after every batch until the timeout (None: forever)."""
    # query = (_complete_writer(counts.orderBy(sf.col(COUNT).desc(), sf.col(WORD).asc()), checkpoint)
    #          .format("console").option("truncate", False).trigger(processingTime=WATCH_TRIGGER).start())
    # try: query.awaitTermination(timeout)
    # finally: query.stop()
def _complete_writer(counts: "DataFrame", checkpoint: str | None) -> "DataStreamWriter"
    # writer = counts.writeStream.outputMode(OUTPUT_MODE)
    # return writer if checkpoint is None else writer.option("checkpointLocation", checkpoint)
```

**Notes (verified on Spark 4.3, 2026-12-14):**
- `StreamingQuery.awaitTermination(timeout: Optional[int] = None)`: the timeout is in seconds, and `None` waits
  forever, so `watch` passes `timeout` straight through. After a timeout it returns `False` and `stop()` ends the
  query cleanly (three repeats, no error).
- `recentProgress` is a list of `StreamingQueryProgress` objects with an int `numInputRows`. An `availableNow` run
  over the sample gives one entry (`[5]`). With nothing new it gives `[0]`.
- `dropTempView(MEMORY_TABLE)` lets the next run reuse the name (verified: the rerun worked).
- `orderBy` on the aggregated stream is allowed in `complete` mode; the console shows the sorted table.
- The console sink prints `Batch: N` headers and a `+---+` table from the JVM to the process's stdout. Non-ASCII
  characters may show as `?` there.

### 5.5 Shuffle partitions

A streaming aggregation keeps its state in `spark.sql.shuffle.partitions` partitions (default 200), and each one
writes state files on every batch. All prototype runs used 1 partition and took about 5 s per once run at
`local[1]`. The default of 200 wasn't timed. `SPARK_CONFIG` sets 1 partition for the CLI, and the integration tests
set the same value (§7.2). The data is small, so one partition is enough.

### 5.6 `report.py`

```python
NO_NEW_LINES = "No new lines: nothing to count."

def format_report(report: WordCountReport) -> str
```

Lines, each ending in `\n`, no trailing whitespace:
1. `Lines read in this run: <lines_read>`
2. If `lines_read == 0`: `NO_NEW_LINES`, and nothing else.
3. Otherwise: `Words: <sum of counts> (<number of counts> distinct)`, a blank line, then
   `common.table.format_table(("Word", "Count"), rows, left_aligned=1)` with rows `(word, str(count))` in the
   report's order. An empty `counts` list gives the table's `(none)`.

Split it into private helpers if needed to stay under the complexity limit.

### 5.7 `common/cli.py` (moved helper)

`positive_int` moves unchanged from `als_recommender/__main__.py` to `common/cli.py`, now with a second user. The
`als_recommender` CLI imports it from there. Its unit test moves from
`tests/unit/pyspark_aws_projects/als_recommender/main_test.py` to `tests/unit/pyspark_aws_projects/common/cli_test.py`
(no test case is lost). The als `--blocks 0`/`--blocks x` CLI tests stay where they are.

```python
def positive_int(value: str) -> int
    # int(value); < 1 -> raise argparse.ArgumentTypeError(f"must be a positive integer: {value}")
```

### 5.8 `__main__.py`

```python
APP_NAME = "streaming-wordcount"

def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace
    # argparse (prog=APP_NAME):
    #   positional "folder" (help: folder of text files to count)
    #   --watch            (store_true; help: keep watching the folder and print the counts after every batch)
    #   --timeout SECONDS  (type positive_int, default None; help: with --watch, stop after this many seconds)
    #   --checkpoint DIR   (default None; help: keep counts and the files already read between runs)
    #   --timeout without --watch -> parser.error("--timeout needs --watch")  (exit 2)
def main(argv: Sequence[str] | None = None) -> int
    # args = _parse_args(argv)
    # if not Path(args.folder).is_dir(): stderr "error: input folder not found: {folder}\n"; return 1
    #   (no Spark started; also when the path is a file)
    # spark = create_spark_session(APP_NAME, config=SPARK_CONFIG)
    # try:
    #     counts = count_words(read_lines(spark, args.folder))
    #     if args.watch:
    #         sys.stdout.write(f"Watching {args.folder}, stop with Ctrl+C\n"); sys.stdout.flush()
    #         watch(counts, args.checkpoint, args.timeout)
    #     else:
    #         sys.stdout.write(format_report(count_once(spark, counts, args.checkpoint)))
    # finally: spark.stop()
    # return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

Usage: `uv run python -m pyspark_aws_projects.streaming data/streaming [--watch [--timeout 60]]
[--checkpoint output/checkpoint]`.

## 6. Error contract and edge cases (Spark 4.3, verified 2026-12-14 unless marked)

| Input | Behavior |
|---|---|
| Folder missing, or the path is a file (CLI) | stderr `error: input folder not found: <path>`, exit 1, Spark not started |
| Empty folder | `Lines read in this run: 0` + `No new lines: nothing to count.` |
| Only blank lines | `lines_read` > 0, `Words: 0 (0 distinct)`, table `(none)` |
| `_x.txt`, `.x.txt`, subfolders | ignored |
| CRLF, tabs, leading/trailing/double spaces | split correctly; empty tokens dropped |
| `Mic`, `mic`, `Mic.` | three different words |
| Checkpoint rerun with no new files | `lines_read` 0, the `NO_NEW_LINES` message (§3.3) |
| Checkpoint rerun with new files | only the new lines are read; counts are running totals |
| `--timeout` without `--watch`; `--timeout 0`, `--timeout x`; no folder argument | argparse usage error, exit 2 |
| A failing query (e.g. a broken checkpoint) | `awaitTermination` raises `StreamingQueryException`; it propagates after `spark.stop()` |
| Non-ASCII words with stdout piped on Windows (cp1251) | `UnicodeEncodeError` in `sys.stdout.write` (verified). Known limitation; the CLI tests use ASCII words |
| Ctrl+C in watch mode | not handled; the `finally` blocks stop the query and Spark if Python gets the interrupt (**not verified**; manual check in the PLAN) |
| Windows without `HADOOP_HOME`/winutils | **not verified**; streaming writes checkpoint/state files, so the integration tests use `local_writes` |

## 7. Testing

### 7.1 Layout

```
tests/
├── shared/
│   ├── constants.py                          + STREAMING_SAMPLE_FILES, STREAMING_SAMPLE_COUNTS,
│   │                                           STREAMING_SAMPLE_REPORT, STREAMING_REFERENCE_COUNTS (§7.4, §9)
│   └── factories/streaming.py                WordCountFactory
├── unit/pyspark_aws_projects/
│   ├── common/cli_test.py                    positive_int (moved + new cases)
│   └── streaming/                            (delete .gitkeep)
│       ├── conftest.py                       `frame`, `functions`, `spark_mock` fixtures
│       ├── rows_test.py
│       ├── report_test.py
│       ├── stream_test.py
│       └── main_test.py
└── integration/
    ├── conftest.py                           + `streaming_spark`, `text_folder` fixtures
    ├── streaming_schema_spark_test.py        WORD_SEPARATOR ↔ Spark's split
    ├── streaming_stream_spark_test.py        stream wrappers ↔ real Structured Streaming
    ├── streaming_reference_data_test.py      once run ↔ data/streaming/WordData.txt (skips if absent)
    └── streaming_cli_subprocess_test.py      CLI ↔ Python subprocess
```

`schema.py` and `models.py` have no logic and no test file of their own.

### 7.2 Test helpers (exact)

**`tests/shared/factories/streaming.py`**, in the style of `tests/shared/factories/employee.py`:

```python
_WORD_COUNT = WordCount(word="Mic", count=1)

class WordCountFactory:
    @staticmethod
    def build(**overrides: Any) -> WordCount            # replace(_WORD_COUNT, **overrides)
    @staticmethod
    def build_row(**overrides: Any) -> Row              # Row(word=..., count=...) via asdict
```

**`tests/unit/pyspark_aws_projects/streaming/conftest.py`**

```python
@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock          # mocker.MagicMock(name="counts")
@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock      # mocker.patch.object(stream, "sf")
@pytest.fixture
def spark_mock(mocker: MockerFixture) -> MagicMock     # mocker.MagicMock(name="spark")
```

The writer chain on a mock is `frame.writeStream.outputMode.return_value...`. Assert the call arguments of each link
(plain values: `"complete"`, `"memory"`, `MEMORY_TABLE`, `availableNow=True`, `"console"`, `"truncate", False`,
`processingTime=WATCH_TRIGGER`, the checkpoint path), not column expressions.

**`tests/integration/conftest.py`** (additions):

```python
@pytest.fixture(scope="module")
def streaming_spark(spark: SparkSession) -> Iterator[SparkSession]:
    """The session spark with SPARK_CONFIG applied for a module, restored afterwards."""
    # remember spark.conf.get(key) for each SPARK_CONFIG key, spark.conf.set(...), yield, set the old values back

@pytest.fixture
def text_folder(tmp_path: Path) -> Callable[[Mapping[str, bytes]], Path]:
    """Write {relative name: bytes} under tmp_path/"in" (creating subfolders) and return that folder."""
```

Files are written as **bytes**, so CRLF and tabs are exact on every OS.

### 7.3 What each test file must cover

- **cli_test** (common): `positive_int("3") == 3` (moved), `"1"` → 1, `"0"` and `"-2"` raise
  `argparse.ArgumentTypeError` with `must be a positive integer`, `"x"` raises `ValueError`.
- **rows_test**: rows from `WordCountFactory.build_row` become `WordCount`s sorted by count desc, then word asc
  (input in a shuffled order; includes a count tie and `Mic`/`mic`). Empty → `[]`.
- **report_test**: `format_report(STREAMING_SAMPLE_REPORT)` equals the §7.4 string exactly. `lines_read=0` →
  exactly `"Lines read in this run: 0\nNo new lines: nothing to count.\n"`. `lines_read=2, counts=[]` → the
  `Words: 0 (0 distinct)` line, a blank line and `(none)`. No line has trailing whitespace; the text ends with
  exactly one `\n`.
- **stream_test**:
  - `read_lines` returns `spark.readStream.text(folder)`.
  - `count_words` calls `sf.split(<col VALUE>, WORD_SEPARATOR)`, `sf.explode`, `.alias(WORD)`, filters, groups by
    `WORD` and calls `count()`; it returns the counted frame.
  - `count_once` without a checkpoint: the chain `writeStream.outputMode("complete").format("memory")
    .queryName(MEMORY_TABLE).trigger(availableNow=True).start()`, `awaitTermination()` called with no argument,
    `spark.table(MEMORY_TABLE).collect()`, `dropTempView(MEMORY_TABLE)`. `recentProgress` of
    `[SimpleNamespace(numInputRows=4), SimpleNamespace(numInputRows=1)]` → `lines_read == 5`; the rows become
    sorted `WordCount`s. With a checkpoint: `option("checkpointLocation", path)` right after `outputMode`.
    When `collect()` raises, `dropTempView` is still called and the error propagates.
  - `watch`: orders by count desc and word asc (patched `sf`), writes with `format("console")`,
    `option("truncate", False)`, `trigger(processingTime=WATCH_TRIGGER)`, calls `awaitTermination(timeout)` with
    the given value (`5` and `None`), then `stop()`. When `awaitTermination` raises, `stop()` is still called and
    the error propagates. With a checkpoint, the option is set.
- **main_test** (patch `create_spark_session`, `read_lines`, `count_words`, `count_once`, `watch` in the
  `__main__` module; the folder is `tmp_path`): once mode prints `format_report` of `count_once`'s result, returns
  0, passes `SPARK_CONFIG`, and stops Spark. `--checkpoint DIR` reaches `count_once` (and `watch`). `--watch`
  prints the `Watching …` line, calls `watch(counts, None, None)`, and doesn't call `count_once`.
  `--watch --timeout 7` passes 7. When `count_once` or `watch` raises, `stop()` is still called and the error
  propagates. A missing folder and a file path → exit 1, the message names the path, no Spark starts.
  `--timeout 5` without `--watch`, `--timeout 0`, `--timeout x` and no args → `SystemExit` code 2. The default
  `argv` is `sys.argv`.
- **streaming_schema_spark_test** (`streaming_spark`, a static `createDataFrame`): `sf.split(VALUE, WORD_SEPARATOR)`
  on `"  Mic\tmic"` gives `["", "Mic", "mic"]` and on `"Bag Mic"` gives `["Bag", "Mic"]`. This is why empty tokens
  are filtered.
- **streaming_stream_spark_test** (`streaming_spark`, `local_writes`, `text_folder`):
  - **Sample:** `count_once` on `STREAMING_SAMPLE_FILES` → `WordCountReport(5, STREAMING_SAMPLE_COUNTS)` (§7.4),
    which also proves CRLF, tabs, blank lines, and that `_`/`.` files and subfolders are ignored.
  - **Empty folder** → `WordCountReport(0, [])`. **Blank lines only** (`b"\n\n"`) → `lines_read == 2`, `counts == []`.
  - **Checkpoint** (`tmp_path / "checkpoint"`): run 1 gives the sample report. Run 2 with no new files gives
    `WordCountReport(0, [])`. Then add `d.txt` = `b"Mic\n"`. Run 3 gives `lines_read == 1` and the sample counts
    with `Mic` at 4.
  - **Watch:** `watch(counts, None, timeout=3)` on the sample returns, and afterwards `spark.streams.active == []`.
  - Every query is a new `count_words(read_lines(...))`. If Spark behaves differently from §3 or §6, stop and report.
- **streaming_reference_data_test**: skips unless `data/streaming/WordData.txt` exists. It copies the file into a
  `tmp_path` folder (so extra files in `data/streaming/` don't change the result), runs `count_once`, and checks
  `WordCountReport(55, STREAMING_REFERENCE_COUNTS)`.
- **streaming_cli_subprocess_test** (`local_writes`; each Spark start costs about 10–15 s, so start Spark only
  twice): the sample folder in once mode → exit 0, stdout equals `format_report(WordCountReport(5,
  STREAMING_SAMPLE_COUNTS))`, stderr has no `[Stage`/`psutil`. `--watch --timeout 10` on the sample → exit 0,
  stdout contains `Watching`, `Batch: 0` and a line matching `\|Mic\s*\|3\s*\|`. A missing folder → exit 1 and the
  stderr message (no Spark start).

### 7.4 Sample sets

**Integration sample** (`STREAMING_SAMPLE_FILES: dict[str, bytes]` in `tests/shared/constants.py`; the literal
bytes are what's being tested, so they're literals, not factory output):

```python
STREAMING_SAMPLE_FILES = {
    "a.txt": b"Mic Apple\n  Mic\tmic\n\nApple.\r\n",
    "b.txt": b"Bag Mic\n",
    "_ignored.txt": b"Hidden\n",
    ".hidden.txt": b"Hidden\n",
    "sub/c.txt": b"Sub\n",
}
```

Verified result (2026-12-14): 5 lines read (4 from `a.txt` including the blank one, 1 from `b.txt`), and counts
`Mic 3, Apple 1, Apple. 1, Bag 1, mic 1` (7 words, 5 distinct). `STREAMING_SAMPLE_COUNTS` is that list in §4.1
rule 3 order, built with `WordCountFactory.build`.

**Unit report sample** (`STREAMING_SAMPLE_REPORT`): `WordCountReport(lines_read=4, counts=[Mic 3, Apple 2, Bag 1,
mic 1])`, built with `WordCountFactory.build`. `format_report` gives (rendered with `common.table.format_table`,
2026-12-14):

```
Lines read in this run: 4
Words: 7 (4 distinct)

Word   Count
Mic        3
Apple      2
Bag        1
mic        1
```

## 8. Tooling and repo changes

1. No new dependency: `spark` group only. `.github/projects.json`:
   `"streaming": { "groups": ["spark"], "depends_on": ["common"] }`, added in the first session that adds tests.
   `select_projects_test` requires a listed project to have unit and integration test files, so that session also
   adds `streaming_schema_spark_test`. `tests/shared/` and `tests/integration/conftest.py` are shared files, so
   this PR's CI runs every project.
2. No settings class and no env vars read by the code, so no `.env.example` change.
3. CI already installs Java for the `spark` group. No workflow change.
4. `data/.gitignore` already ignores everything in `data/`. The CLI's `--checkpoint` folder is user-chosen; the
   manual check uses `output/checkpoint` (`output/` is in the root `.gitignore`; `out/` is **not**).

## 9. Reference answers (`Code/05-Spark Streaming/WordData.txt`)

55 lines, one word each, no trailing newline (so `wc -l` says 54). Counted with plain Python, 2026-12-14:

| Word | Chair | Apple | Mic | Bag | Book | Laptop | Mobile |
|---|---|---|---|---|---|---|---|
| Count | 15 | 10 | 10 | 5 | 5 | 5 | 5 |

That's 55 words, 7 distinct. These are also the course's DataFrame word-count quiz answers (`context.md` §4). The
expected CLI output:

```
Lines read in this run: 55
Words: 55 (7 distinct)

Word    Count
Chair      15
Apple      10
Mic        10
Bag         5
Book        5
Laptop      5
Mobile      5
```

## 10. Docs to update

- `src/pyspark_aws_projects/streaming/README.md`: Status → implemented, both run modes, the checkpoint demo
  (§3.3), a pointer to this spec.
- `data/README.md`: "For `streaming`: copy `WordData.txt` from `Code/05-Spark Streaming/` into `data/streaming/`
  (a folder, because the CLI reads every file in it; `06-ETL/WordData.txt` is a different file)."
- Root `README.md`: `streaming` implemented; the reference test skips without `data/streaming/WordData.txt`; the
  streaming integration tests need `HADOOP_HOME` on Windows.
