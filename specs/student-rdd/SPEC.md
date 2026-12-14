# student-rdd: Student Data Analysis with the RDD API (course project 1)

## 1. Goal and scope

Compute the eight "Mini Project 1" metrics from `StudentData.csv` with the **PySpark RDD API**. Run the analysis from
the command line and print a text report. This project also adds the shared Spark plumbing (dependency group, session
helper, test fixtures, coverage settings) that later projects reuse.

**Non-goals:** DataFrames/Spark SQL (project 2), writing output files (`saveAsTextFile` needs `winutils` on Windows),
Databricks, AWS, a data download script.

## 2. Input data

- File: `StudentData.csv` with header `age,gender,name,course,roll,marks,email` and 1000 data rows. It's copied by hand
  from the course clone (`Code/02-Spark RDDs/StudentData.csv`) into `data/` (gitignored, never committed).
- Every row has exactly 7 comma-separated fields. Names and emails contain spaces but no commas. `age` and `marks` are
  integers. `roll` keeps its leading zeros, so it stays a `str`.
- The input may contain blank lines, Windows line endings, or only the header. See §6 for the rules.

## 3. Metrics (the eight tasks)

| # | Metric | Report field | Rule |
|---|---|---|---|
| 1 | Number of students | `total_students` | count of data rows |
| 2 | Total marks by gender | `total_marks_by_gender` | sum of `marks` per `gender` |
| 3 | Passed / failed | `passed`, `failed` | passed = `marks > 50` (**strict**: 50 fails, as in the course code); failed = total − passed |
| 4 | Students per course | `students_per_course` | count per `course` |
| 5 | Total marks per course | `total_marks_per_course` | sum of `marks` per `course` |
| 6 | Average marks per course | `average_marks_per_course` | (sum, count) pair pattern, float, unrounded |
| 7 | Min and max marks per course | `marks_range_per_course` | `(min, max)` per course, computed in **one** `reduceByKey` over `(min, max)` pairs |
| 8 | Average age by gender | `average_age_by_gender` | (sum, count) pair pattern, float, unrounded |

Reference answers for the real file are in §9.

## 4. Architecture

Pure functions hold all the logic. Thin Spark wrappers only chain RDD calls with **named** functions (no lambdas),
so unit tests can run the wrappers against an in-memory fake RDD.

```
src/pyspark_aws_projects/
├── common/
│   ├── __init__.py            (empty)
│   └── spark_session.py       create_spark_session(): shared by all projects
└── student_rdd/
    ├── __init__.py            (exists, keep empty)
    ├── __main__.py            CLI: python -m pyspark_aws_projects.student_rdd <csv>
    ├── models.py              Student, StudentReport, MarkRange
    ├── parsing.py             HEADER, FIELD_COUNT, MalformedRowError, is_data_line, parse_line
    ├── aggregations.py        pure key/value mappers and reducers
    ├── analysis.py            RDD wrappers: load_students, the 8 metrics, build_report
    └── report.py              format_report()
```

Dependency direction: `__main__` → `analysis`, `report`, `common.spark_session`. `analysis` → `parsing`,
`aggregations`, `models`. `parsing`, `aggregations` and `report` → `models`. Nothing imports `__main__`.

### 4.1 Hard rules for all Spark code (Windows findings, verified 2026-12-12)

1. **Never call `RDD.first()`, `take()`, `top()`, `takeOrdered()` or `isEmpty()`** in `src/` or tests. On Windows
   these stop reading partway and crash the Python worker ("Python worker exited unexpectedly"). Use full actions
   instead: `count()`, `collect()`, `collectAsMap()`. Drop the header with a filter (§6), not with `first()`.
2. **`PYSPARK_PYTHON` must be the running interpreter.** The owner's machine has a global `PYSPARK_PYTHON` pointing at
   a system Python 3.12 that has no PySpark, so every worker crashes. `create_spark_session` always overrides it for
   the current process (§5.1).
3. Wrappers pass module-level named functions to `map`/`filter`/`reduceByKey`/`mapValues`, never lambdas or closures.
4. No `print()` (ruff T201). The CLI writes with `sys.stdout.write` / `sys.stderr.write`.

## 5. Modules, signatures and behavior

Signatures are exact. All code is fully typed (mypy strict also checks the tests). Docstrings are at most 3 lines.

### 5.1 `common/spark_session.py`

```python
DEFAULT_MASTER = "local[*]"
LOG_LEVEL = "ERROR"
QUIET_CONFIG = {"spark.ui.showConsoleProgress": "false"}   # no progress bar; caller config may override

def use_current_python(environ: MutableMapping[str, str]) -> None:
    """Point Spark's Python workers at the running interpreter."""
    # sets environ["PYSPARK_PYTHON"] = sys.executable (always overwrites)

def create_spark_session(
    app_name: str,
    master: str = DEFAULT_MASTER,
    config: Mapping[str, str] | None = None,
) -> SparkSession:
    # 1. use_current_python(os.environ)
    # 2. builder = SparkSession.builder.appName(app_name).master(master)
    # 3. for key, value in {**QUIET_CONFIG, **(config or {})}.items(): builder = builder.config(key, value)
    # 4. session = builder.getOrCreate(); session.sparkContext.setLogLevel(LOG_LEVEL); return session
```

Unit tests patch the `SparkSession` name in this module with `mocker.patch.object(spark_session, "SparkSession")`,
never the class's `builder` attribute.

### 5.2 `student_rdd/models.py`

```python
type MarkRange = tuple[int, int]  # (min, max)


@dataclass(frozen=True, slots=True)
class Student:
    age: int
    gender: str
    name: str
    course: str
    roll: str
    marks: int
    email: str


@dataclass(frozen=True, slots=True)
class StudentReport:
    total_students: int
    total_marks_by_gender: dict[str, int]
    passed: int
    failed: int
    students_per_course: dict[str, int]
    total_marks_per_course: dict[str, int]
    average_marks_per_course: dict[str, float]
    marks_range_per_course: dict[str, MarkRange]
    average_age_by_gender: dict[str, float]
```

`Student` is shipped to Spark workers by pickle. A module-level frozen slots dataclass pickles fine on 3.13.

### 5.3 `student_rdd/parsing.py`

```python
HEADER = "age,gender,name,course,roll,marks,email"
FIELD_COUNT = 7

class MalformedRowError(ValueError):
    def __init__(self, reason: str, line: str) -> None:
        super().__init__(f"{reason}: {line!r}")

def is_data_line(line: str) -> bool:
    # False for blank/whitespace-only lines and for the header (compared after line.strip()); True otherwise

def parse_line(line: str) -> Student:
    # fields = line.strip().split(",")
    # len(fields) != FIELD_COUNT  -> MalformedRowError(f"expected {FIELD_COUNT} fields, got {len(fields)}", line)
    # age/marks not int           -> MalformedRowError(f"invalid integer in field '{field}'", line) from the ValueError
    # other fields are kept as-is (no per-field strip); roll stays a str
```

Use a private helper `_parse_int(field: str, raw: str, line: str) -> int` to keep complexity ≤ 5. The custom
exception class keeps ruff TRY003 quiet. Re-raise with `from err` (B904).

### 5.4 `student_rdd/aggregations.py` (pure, no pyspark import)

```python
PASS_MARK = 50

def is_passed(student: Student) -> bool                      # student.marks > PASS_MARK
def gender_and_marks(student: Student) -> tuple[str, int]
def gender_and_age(student: Student) -> tuple[str, int]
def course_and_marks(student: Student) -> tuple[str, int]
def course_and_one(student: Student) -> tuple[str, int]      # (course, 1)
def add(left: int, right: int) -> int
def to_sum_count(value: int) -> tuple[int, int]               # (value, 1)
def merge_sum_count(left: tuple[int, int], right: tuple[int, int]) -> tuple[int, int]
def mean_of(sum_count: tuple[int, int]) -> float              # sum / count; count is never 0 here (one per key)
def to_range(value: int) -> MarkRange                         # (value, value)
def merge_ranges(left: MarkRange, right: MarkRange) -> MarkRange   # (min of mins, max of maxes)
```

### 5.5 `student_rdd/analysis.py` (thin RDD wrappers)

```python
def load_students(sc: SparkContext, path: str) -> RDD[Student]
    # sc.textFile(path).filter(is_data_line).map(parse_line)
def count_students(students: RDD[Student]) -> int
def total_marks_by_gender(students: RDD[Student]) -> dict[str, int]
def count_passed_failed(students: RDD[Student]) -> tuple[int, int]        # (passed, failed)
def count_students_per_course(students: RDD[Student]) -> dict[str, int]
def total_marks_per_course(students: RDD[Student]) -> dict[str, int]
def average_marks_per_course(students: RDD[Student]) -> dict[str, float]
def marks_range_per_course(students: RDD[Student]) -> dict[str, MarkRange]
def average_age_by_gender(students: RDD[Student]) -> dict[str, float]
def build_report(students: RDD[Student]) -> StudentReport
    # students.cache() first (8 actions reuse it), then call the 8 functions above
```

Private helpers that remove duplication:

```python
def _sum_by_key(pairs: RDD[tuple[str, int]]) -> dict[str, int]
    # pairs.reduceByKey(add).collectAsMap()
def _average_by_key(pairs: RDD[tuple[str, int]]) -> dict[str, float]
    # pairs.mapValues(to_sum_count).reduceByKey(merge_sum_count).mapValues(mean_of).collectAsMap()
```

Mapping: totals use `_sum_by_key(students.map(gender_and_marks))` etc. Counts per course use
`_sum_by_key(students.map(course_and_one))`. The range uses
`students.map(course_and_marks).mapValues(to_range).reduceByKey(merge_ranges).collectAsMap()`. Passed/failed is
`passed = students.filter(is_passed).count()` and `failed = students.count() - passed`.

Only these RDD methods may be used: `textFile`, `filter`, `map`, `mapValues`, `reduceByKey`, `count`,
`collectAsMap`, `cache`. The unit-test fake (§7.2) implements exactly that set.

### 5.6 `student_rdd/report.py`

```python
def format_report(report: StudentReport) -> str
```

Exact output: a two-line summary, then two tables, each preceded by a blank line and a title line. Every line ends in
`\n` and has no trailing whitespace. Rows are sorted by key (the union of keys across the metrics in the table; a
metric with no entry for a key shows `-`). The first column is left-aligned, the others right-aligned, columns are
separated by two spaces and as wide as their longest cell. Floats use 2 decimals. A table with no rows prints `(none)`
in place of its header and rows. Example (real data):

```
Students: 1000
Passed: 630, Failed: 370

By gender
Gender  Total marks  Avg age
Female        29636    28.49
Male          30461    28.52

By course
Course  Students  Total marks  Avg marks  Min/max
Cloud        192        11443      59.60    20/99
DB           157         9270      59.04    20/98
DSA          176        10950      62.22    20/99
MVC          157         9585      61.05    22/99
OOP          152         8916      58.66    20/99
PF           166         9933      59.84    20/99
```

Private helpers: `_table(headers, rows)` (layout), `_cell(values, key, render)` (value or `-`), and row builders for
each table. Callers pre-format values as strings: `str(int)`, `f"{x:.2f}"`, `f"{lo}/{hi}"`.

### 5.7 `student_rdd/__main__.py`

```python
APP_NAME = "student-rdd"

def main(argv: Sequence[str] | None = None) -> int
    # argparse: one positional "path" (help: path to StudentData.csv); bad args -> argparse exits 2
    # if not Path(path).is_file(): sys.stderr.write(f"error: input file not found: {path}\n"); return 1  (no Spark started)
    # spark = create_spark_session(APP_NAME)
    # try: report = build_report(load_students(spark.sparkContext, path)); sys.stdout.write(format_report(report))
    # finally: spark.stop()
    # return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

Usage: `uv run python -m pyspark_aws_projects.student_rdd data/StudentData.csv`.

## 6. Error contract and edge cases

| Input | Behavior |
|---|---|
| Header line (with or without surrounding whitespace/`\r`) | skipped by `is_data_line` |
| Blank or whitespace-only line | skipped |
| Header-only or empty file | `total_students=0`, `passed=failed=0`, all mappings `{}`; report prints `(none)` |
| Row with ≠ 7 fields | `MalformedRowError("expected 7 fields, got N: '<line>'")`. Under Spark it surfaces wrapped in a Java error whose message contains this text |
| Non-integer `age`/`marks` | `MalformedRowError("invalid integer in field 'marks': '<line>'")` |
| `marks == 50` | failed. `51` passed |
| Missing input file (CLI) | stderr `error: input file not found: <path>`, exit code 1, Spark not started |
| Missing CLI argument | argparse usage error, exit code 2 |

## 7. Testing

### 7.1 Layout (unit tests mirror `src/`)

```
tests/
├── conftest.py                                   (exists, unchanged)
├── shared/
│   ├── constants.py                              reference answers (§9)
│   └── factories/student.py                      StudentFactory
├── unit/
│   ├── mocks.py                                  FakeRDD
│   └── pyspark_aws_projects/
│       ├── common/spark_session_test.py
│       └── student_rdd/
│           ├── parsing_test.py
│           ├── aggregations_test.py
│           ├── analysis_test.py
│           ├── report_test.py
│           └── main_test.py                      tests for __main__.py
└── integration/
    ├── conftest.py                               session-scoped `spark` fixture
    ├── common_spark_session_local_spark_test.py         create_spark_session ↔ local Spark (worker launch smoke test)
    ├── student_rdd_analysis_spark_test.py        analysis ↔ Spark on factory-built CSVs in tmp_path
    ├── student_rdd_reference_data_test.py        analysis ↔ Spark on data/StudentData.csv (skips if absent)
    └── student_rdd_cli_subprocess_test.py        CLI ↔ Python subprocess
```

Every test file basename is unique across the tree. Delete the `.gitkeep` files in directories that gain files.

### 7.2 Test helpers (exact)

**`tests/shared/factories/student.py`**

```python
_DEFAULT = Student(age=28, gender="Female", name="Ann Lee", course="DB", roll="02984", marks=59, email="ann@x.com")


class StudentFactory:
    @staticmethod
    def build(**overrides: Any) -> Student:
        return replace(_DEFAULT, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        s = StudentFactory.build(**overrides)
        return ",".join([str(s.age), s.gender, s.name, s.course, s.roll, str(s.marks), s.email])
```

**`tests/unit/mocks.py`**: an in-memory stand-in for exactly the RDD methods in §5.5:

```python
class FakeRDD[T]:
    """In-memory stand-in for the RDD methods the projects use (no Spark)."""

    def __init__(self, items: Iterable[T]) -> None:
        self._items = list(items)
        self.cached = False

    def map[U](self, f: Callable[[T], U]) -> "FakeRDD[U]":
        return FakeRDD(f(x) for x in self._items)

    def filter(self, f: Callable[[T], bool]) -> "FakeRDD[T]":
        return FakeRDD(x for x in self._items if f(x))

    def mapValues[K, V, U](self: "FakeRDD[tuple[K, V]]", f: Callable[[V], U]) -> "FakeRDD[tuple[K, U]]":  # noqa: N802
        return FakeRDD((k, f(v)) for k, v in self._items)

    def reduceByKey[K, V](self: "FakeRDD[tuple[K, V]]", f: Callable[[V, V], V]) -> "FakeRDD[tuple[K, V]]":  # noqa: N802
        acc: dict[K, V] = {}
        for k, v in self._items:
            acc[k] = f(acc[k], v) if k in acc else v
        return FakeRDD(acc.items())

    def collectAsMap[K, V](self: "FakeRDD[tuple[K, V]]") -> dict[K, V]:  # noqa: N802
        return dict(self._items)

    def count(self) -> int:
        return len(self._items)

    def cache(self) -> "FakeRDD[T]":
        self.cached = True
        return self
```

Unit tests pass it to the wrappers with `cast("RDD[Student]", FakeRDD([...]))`. For `load_students`, build
`sc = mocker.MagicMock()` with `sc.textFile.return_value = FakeRDD([...lines...])`. If the `noqa`/self-type pattern
fails mypy or ruff, stop and report.

**`tests/integration/conftest.py`**

```python
@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = create_spark_session(
        "tests",
        master="local[1]",
        config={
            "spark.ui.enabled": "false",
            "spark.python.use.daemon": "false",
            "spark.default.parallelism": "1",
        },
    )
    yield session
    session.stop()
```

`local[1]` with `spark.default.parallelism=1` halves the Python worker launches per job (each costs seconds on
Windows), so full-report runs take about 30 s instead of 60 s. `spark.python.use.daemon=false` is required. On Linux (CI) the daemon forks workers, and forked workers aren't
measured by coverage, so the integration coverage gate fails.

### 7.3 What each test file must cover

- **parsing_test**: header skipped (plain, padded, `\r`), blank and whitespace lines skipped, data line kept. Valid
  line → exact `Student` (roll `"02984"` keeps its zero). 6 and 8 fields → error with "expected 7 fields, got N". Bad
  `age`, bad `marks` → "invalid integer in field '…'". The error is a `ValueError` subclass.
- **aggregations_test**: every function, including `is_passed` at 49/50/51 and `merge_ranges` where the min and max
  come from different sides.
- **analysis_test** (FakeRDD): every wrapper on a small hand-computed set of students (2 genders, 2+ courses,
  marks 50 and 51 present). An empty RDD gives zeros/`{}`. `load_students` skips the header and blank lines and calls
  `textFile` with the path. `build_report` marks the RDD cached and fills every field.
- **report_test**: exact full string for a populated report, `(none)` for empty tables, 2-decimal rounding, rows
  sorted, `-` for a key missing from one metric, no trailing whitespace, columns widen to the longest cell.
- **main_test**: patch `create_spark_session`, `load_students`, `build_report` in the `__main__` module with
  `mocker.patch.object`. Cover: success → output written, return 0, `stop()` called. `build_report` raises → `stop()`
  still called and the exception propagates. Missing file → return 1, stderr message, `create_spark_session` not
  called. No args → `SystemExit` with code 2. Use `tmp_path` for an existing file and `capsys` for output.
- **spark_session_test**: `use_current_python` overwrites an existing value in a plain dict. `create_spark_session`
  passes app name, master and each config pair to the builder and returns `getOrCreate()`'s result, with default
  master and only the quiet config. Caller config overrides the quiet defaults. It sets the log level to `ERROR`. It sets `os.environ["PYSPARK_PYTHON"]` (use `monkeypatch` to isolate the env).
- **common_spark_session_local_spark_test**: the session-scoped fixture runs a real job,
  `spark.sparkContext.parallelize([1, 2, 3]).map(add_one).collect()`. Define `add_one` in the test module, not as a
  lambda.
- **student_rdd_analysis_spark_test**: write CSVs to `tmp_path` from `StudentFactory.build_line` with the `HEADER`
  first line. Check `build_report` gives the hand-computed values, a blank-lines/CRLF file and a header-only file load
  correctly (checked with single metrics such as `count_students`, not a full `build_report`, to save Spark jobs; the
  empty full report is covered by the `FakeRDD` unit test), and a malformed row raises `pytest.raises(Exception, match="expected 7 fields")`. If Spark's
  wrapped message doesn't contain the text, stop and report.
- **student_rdd_reference_data_test**: `pytest.mark.skipif` when `data/StudentData.csv` is missing (path from
  `Path(__file__).resolve().parents[2]`). Compares every report field with `tests/shared/constants.py`, using
  `pytest.approx(abs=0.005)` for averages.
- **student_rdd_cli_subprocess_test**: `subprocess.run([sys.executable, "-m", "pyspark_aws_projects.student_rdd",
  str(csv)], capture_output=True, text=True, check=False, timeout=180)`. Exit 0, the report contains `Students: N`, and stderr has no `[Stage` progress bar or `psutil` warning.
  A missing path gives exit 1 and the stderr message. (S603 may need `# noqa: S603`; the arguments are not user input.)

## 8. Tooling changes

1. `uv add --group spark "pyspark>=4.3,<4.4"`. PySpark 4.3.0 supports Python 3.11–3.14 and needs Java 17+.
   Also `uv add --group spark psutil`: without it every Python worker prints a "install psutil" warning.
2. `pyproject.toml`:
   - `[tool.uv] default-groups = ["dev", "spark"]`. Plain `uv sync` and CI's `uv sync --locked` then install
     PySpark, and mypy (run from the project venv) sees PySpark's types.
   - `[tool.pytest.ini_options] pythonpath = ["."]`, so tests can import `tests.shared…` and `tests.unit.mocks`.
   - `[tool.coverage.run] patch = ["subprocess"]`. This measures Python code running in Spark workers and in the CLI
     subprocess. Without it, the integration coverage gate can't pass. Verified with coverage 7.18 / pytest-cov 7.1 on
     Windows and in Linux.
3. `.github/workflows/python-tests.yaml`, `integration-tests` job: add before "Install dependencies":
   ```yaml
         - name: Setup Java
           uses: actions/setup-java@v4
           with:
             distribution: temurin
             java-version: "17"
   ```
4. No settings class or env vars → `.env.example` isn't needed. `PYSPARK_PYTHON` is set in code, not configured.

## 9. Reference answers (real `StudentData.csv`, verified with plain Python 2026-12-12)

| Metric | Value |
|---|---|
| total_students | 1000 |
| total_marks_by_gender | Female 29636, Male 30461 |
| passed / failed | 630 / 370 (`>= 50` would give 644; 14 students have exactly 50) |
| students_per_course | Cloud 192, DB 157, DSA 176, MVC 157, OOP 152, PF 166 |
| total_marks_per_course | Cloud 11443, DB 9270, DSA 10950, MVC 9585, OOP 8916, PF 9933 |
| average_marks_per_course | Cloud 59.5990, DB 59.0446, DSA 62.2159, MVC 61.0510, OOP 58.6579, PF 59.8373 |
| marks_range_per_course | Cloud (20, 99), DB (20, 98), DSA (20, 99), MVC (22, 99), OOP (20, 99), PF (20, 99) |
| average_age_by_gender | Female 28.4890, Male 28.5230 |

## 10. Docs to update

- `src/pyspark_aws_projects/student_rdd/README.md`: Status → implemented. Add the run command and a pointer to this
  spec.
- `data/README.md`: add "copy `StudentData.csv` from the course clone into `data/`".
- Root `README.md`: under Tests, note that integration tests need Java 17+. The reference-data test skips when
  `data/StudentData.csv` is missing.
