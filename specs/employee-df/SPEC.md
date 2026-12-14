# employee-df: Employee Data Analysis with the DataFrame API (course project 2)

## 1. Goal and scope

Answer the ten "Mini Project 2" tasks on `OfficeDataProject.csv` with the **PySpark DataFrame API**, including a
**Python UDF** (task 9) and a **DataFrame write** (task 10). Run it from the command line: print a text report and,
when asked, save the task-10 rows as CSV. This project also moves project 1's table layout into `common/` so both
reports share it.

**Non-goals:** Spark SQL temp views, Arrow/pandas UDFs, `inferSchema`, Databricks, AWS, a data download script, a
generic CLI helper shared with `student_rdd` (the two `main`s differ; revisit when a third CLI appears).

## 2. Input data

- File: `OfficeDataProject.csv`, header `employee_id,employee_name,department,state,salary,age,bonus`, 1000 data
  rows, LF line endings. Copied by hand from the course clone (`Code/03-Spark DFs/OfficeDataProject.csv`) into
  `data/` (gitignored, never committed).
- Real-data facts (checked 2026-12-14 with plain Python): `employee_id` 1000–1999, all unique. `salary` 1006–9985,
  `age` 20–50, `bonus` 500–2000, all integers. No empty fields, no quotes, no commas inside names, no duplicate
  rows. 6 departments, 5 states, all 30 state/department pairs present.
- The reader uses an **explicit schema** (§5.2) with `mode=FAILFAST`. Verified Spark 4.3 behavior for other inputs
  is in §6.

## 3. Tasks

| # | Task | Report field | Rule |
|---|---|---|---|
| 1 | Total employees | `total_employees` | row count |
| 2 | Number of departments | (derived) | `len(departments)` |
| 3 | Department names | `departments` | distinct `department`, sorted A→Z |
| 4 | Employees per department | `employees_per_department` | `groupBy(department).count()` |
| 5 | Employees per state | `employees_per_state` | `groupBy(state).count()` |
| 6 | Employees per state and department | `employees_per_state_and_department` | `groupBy(state, department).count()`, key `(state, department)` |
| 7 | Min/max salary per department | `salary_ranges` | ordered by max **asc**, then min **asc** (as in the course). HR and Sales tie on max 9982, so the min decides: HR (1013) before Sales (1103) |
| 8 | NY + Finance + bonus above the NY average bonus | `average_bonus`, `bonus_above_average` | average over **all NY** employees (every department), then a **strict** `bonus > average` filter; rows ordered by `employee_id` |
| 9 | +500 salary when age > 45 (UDF) | `raised_employees`, `total_salary`, `total_salary_after_raise` | **strict** `age > 45` (45 gets nothing); a pickled Python UDF declared `IntegerType` |
| 10 | Save employees with age > 45 | (CLI `--output`) | same `age > 45` filter, **original** salaries (as in the course, task 9 doesn't change the source DataFrame) |

Constants for the thresholds and the task-8 state/department are in `rules.py` (§5.4). Reference answers are in §9.

## 4. Architecture

Pure functions hold the logic: the business rules, converting collected `Row`s into Python values, and formatting
the report. Thin DataFrame wrappers only chain DataFrame calls and pass the collected rows to a converter. Unit
tests run the wrappers against a `MagicMock` DataFrame with `sf` (the functions module) patched, because even
`sf.col("x")` needs a running Spark (verified). They check the wiring and the conversion. Real Spark tests check the
semantics (filters, ordering, UDF), and they live in `tests/integration/`.

```
src/pyspark_aws_projects/
├── common/
│   ├── spark_session.py       (exists, unchanged)
│   └── table.py               format_table(): moved from student_rdd/report.py
├── student_rdd/
│   └── report.py              uses common.table.format_table (behavior unchanged)
└── employee_df/
    ├── __init__.py            (exists, keep empty)
    ├── __main__.py            CLI: python -m pyspark_aws_projects.employee_df <csv> [--output DIR]
    ├── schema.py              column names, HEADER, EMPLOYEE_SCHEMA
    ├── models.py              Employee, SalaryRange, EmployeeReport
    ├── rules.py               thresholds, task-8 filter values, raised_salary() (no pyspark import)
    ├── rows.py                Row -> Python converters (no Spark session needed)
    ├── analysis.py            DataFrame wrappers: load, the ten tasks, build_report, save_seniors
    └── report.py              format_report()
```

Dependency direction: `__main__` → `analysis`, `report`, `rules`, `common.spark_session`. `analysis` → `schema`,
`rules`, `rows`, `models`. `rows` → `schema`, `models`. `report` → `models`, `rules`, `common.table`. Nothing imports
`__main__`.

### 4.1 Hard rules for all Spark code

1. Project 1's rule still holds: **never call `first()`, `take()`, `head()`, `top()`, `takeOrdered()`, `isEmpty()`,
   `show()` or `toPandas()`** in `src/` or tests. Use `count()` and `collect()`. A global aggregate (`agg` with no
   `groupBy`) always returns exactly one row, so read it from `collect()` (§5.5 `single_value`).
2. Import the functions module as **`from pyspark.sql import functions as sf`** (the PySpark 4 docs' alias). `as F`
   fails ruff N812. Never `from pyspark.sql.functions import sum, min, max` (shadows built-ins).
3. Refer to columns through the `schema.py` constants and `sf.col(...)`, never `df.salary` attribute access (a
   `MagicMock` would accept any attribute, so a typo would pass the unit tests).
4. Read `count` columns with `row["count"]`, never `row.count`. `Row` is a tuple, and `row.count` is `tuple.count`.
5. The UDF is created **once at import** with `useArrow=False` (§5.6). Without it, Spark tries to infer a pandas UDF
   type from the type hints and warns `Cannot infer the eval type from type hints`. Arrow would also need pandas
   and pyarrow, which aren't installed. Creating the UDF doesn't need a running Spark (verified).
6. No `print()` (ruff T201). The CLI writes with `sys.stdout.write` / `sys.stderr.write`.
7. DataFrame/SparkSession types are imported under `if TYPE_CHECKING:` and used as string annotations, as in
   `student_rdd/analysis.py`.

## 5. Modules, signatures and behavior

Signatures are exact. Code is fully typed (mypy strict also checks the tests). Docstrings are at most 3 lines.

### 5.1 `common/table.py` (moved from `student_rdd/report.py`)

```python
EMPTY = "(none)"
GAP = "  "

def format_table(headers: Sequence[str], rows: Sequence[Sequence[str]], left_aligned: int = 1) -> list[str]:
    """Lay out rows under headers; the first `left_aligned` columns align left, the rest right."""
    # no rows -> [EMPTY]
    # widths = longest cell per column (header included); columns joined by GAP
    # each line is .rstrip()-ed, so a left-aligned last column leaves no trailing spaces
```

`student_rdd/report.py` drops `_table`, `_align`, `EMPTY`, `GAP` and calls `format_table(headers, rows)`. Its
output doesn't change by a single byte (its existing `report_test.py` must pass unchanged). `_cell`, `MISSING`,
`_two_decimals` and `_range` stay in `student_rdd/report.py`.

### 5.2 `employee_df/schema.py`

```python
EMPLOYEE_ID = "employee_id"
EMPLOYEE_NAME = "employee_name"
DEPARTMENT = "department"
STATE = "state"
SALARY = "salary"
AGE = "age"
BONUS = "bonus"
COLUMNS = (EMPLOYEE_ID, EMPLOYEE_NAME, DEPARTMENT, STATE, SALARY, AGE, BONUS)
HEADER = ",".join(COLUMNS)

EMPLOYEE_SCHEMA = StructType([
    StructField(EMPLOYEE_ID, IntegerType()),
    StructField(EMPLOYEE_NAME, StringType()),
    StructField(DEPARTMENT, StringType()),
    StructField(STATE, StringType()),
    StructField(SALARY, IntegerType()),
    StructField(AGE, IntegerType()),
    StructField(BONUS, IntegerType()),
])  # nullable (the default): Spark forces nullable on file reads anyway
```

### 5.3 `employee_df/models.py`

```python
@dataclass(frozen=True, slots=True)
class Employee:
    employee_id: int
    employee_name: str
    department: str
    state: str
    salary: int
    age: int
    bonus: int


@dataclass(frozen=True, slots=True)
class SalaryRange:
    department: str
    min_salary: int
    max_salary: int


@dataclass(frozen=True, slots=True)
class EmployeeReport:
    total_employees: int
    departments: list[str]                                   # sorted
    employees_per_department: dict[str, int]
    employees_per_state: dict[str, int]
    employees_per_state_and_department: dict[tuple[str, str], int]   # key (state, department)
    salary_ranges: list[SalaryRange]                         # task-7 order
    average_bonus: float | None                              # None when the state has no bonus values
    bonus_above_average: list[Employee]                      # ordered by employee_id
    raised_employees: int
    total_salary: int
    total_salary_after_raise: int
```

### 5.4 `employee_df/rules.py` (pure, no pyspark import)

```python
SENIOR_AGE = 45          # tasks 9 and 10: strictly older than this
RAISE_AMOUNT = 500
BONUS_STATE = "NY"
BONUS_DEPARTMENT = "Finance"

def raised_salary(age: int | None, salary: int | None) -> int | None:
    """Task-9 rule: add the raise when age > SENIOR_AGE; nulls pass through unchanged."""
    # age is None or salary is None -> return salary
    # age > SENIOR_AGE -> salary + RAISE_AMOUNT, else salary
```

The null guard is required. An empty numeric CSV field loads as `null`, and without the guard the UDF crashes with
`TypeError` inside the Python worker (verified).

### 5.5 `employee_df/rows.py` (pure; may import `pyspark.sql.Row` for typing, needs no session)

```python
COUNT = "count"          # column produced by GroupedData.count()
MIN_SALARY = "min_salary"
MAX_SALARY = "max_salary"
BLANK = "(blank)"        # key used when a grouping value is null

def to_values(rows: Sequence[Row], column: str) -> list[str]                 # keeps order; null -> BLANK
def to_counts(rows: Sequence[Row], key: str) -> dict[str, int]              # {row[key]: row[COUNT]}; null key -> BLANK
def to_pair_counts(rows: Sequence[Row], first: str, second: str) -> dict[tuple[str, str], int]   # null -> BLANK
def to_salary_ranges(rows: Sequence[Row]) -> list[SalaryRange]             # keeps order; null department -> BLANK
def to_employees(rows: Sequence[Row]) -> list[Employee]                    # Employee(**row.asDict()); keeps order
def single_value(rows: Sequence[Row]) -> Any                               # rows[0][0] (one-row global aggregate)
```

Use a private `_key(value: str | None) -> str` (null → `BLANK`). It keeps every dict key a `str`, so the report can
sort keys without crashing on `None`.

### 5.6 `employee_df/analysis.py` (thin DataFrame wrappers)

```python
raised_salary_udf = sf.udf(raised_salary, IntegerType(), useArrow=False)   # module level

def load_employees(spark: "SparkSession", path: str) -> "DataFrame"
    # spark.read.schema(EMPLOYEE_SCHEMA).option("header", True).option("mode", "FAILFAST").csv(path)
def count_employees(employees: "DataFrame") -> int                                   # 1: employees.count()
def department_names(employees: "DataFrame") -> list[str]                            # 2, 3
    # to_values(employees.select(DEPARTMENT).dropDuplicates([DEPARTMENT]).orderBy(DEPARTMENT).collect(), DEPARTMENT)
def employees_per_department(employees: "DataFrame") -> dict[str, int]              # 4
def employees_per_state(employees: "DataFrame") -> dict[str, int]                   # 5
def employees_per_state_and_department(employees: "DataFrame") -> dict[tuple[str, str], int]   # 6
    # 4-6: employees.groupBy(<cols>).count().collect() -> to_counts / to_pair_counts
def salary_ranges_by_department(employees: "DataFrame") -> list[SalaryRange]         # 7
    # employees.groupBy(DEPARTMENT)
    #   .agg(sf.min(SALARY).alias(MIN_SALARY), sf.max(SALARY).alias(MAX_SALARY))
    #   .orderBy(sf.col(MAX_SALARY).asc(), sf.col(MIN_SALARY).asc()).collect() -> to_salary_ranges
def average_bonus(employees: "DataFrame", state: str) -> float | None                # 8a
    # single_value(employees.filter(sf.col(STATE) == state).agg(sf.avg(BONUS)).collect())
def bonus_above(employees: "DataFrame", state: str, department: str, threshold: float) -> list[Employee]   # 8b
    # filter((col(STATE) == state) & (col(DEPARTMENT) == department) & (col(BONUS) > threshold))
    #   .orderBy(EMPLOYEE_ID).collect() -> to_employees
def with_raised_salary(employees: "DataFrame") -> "DataFrame"                        # 9
    # employees.withColumn(SALARY, raised_salary_udf(sf.col(AGE), sf.col(SALARY)))
def total_salary(employees: "DataFrame") -> int
    # single_value(employees.agg(sf.sum(SALARY)).collect()) or 0     (sum of no rows is null)
def seniors(employees: "DataFrame") -> "DataFrame"                                   # 9 count, 10 rows
    # employees.filter(sf.col(AGE) > SENIOR_AGE)
def save_seniors(employees: "DataFrame", path: str) -> None                          # 10
    # seniors(employees).coalesce(1).write.mode("overwrite").option("header", True).csv(path)
def build_report(employees: "DataFrame") -> EmployeeReport
    # employees.cache() first (about 12 actions reuse it), then fill every field
```

`build_report` gets task 8 from a private helper so it stays short and has no branch of its own:

```python
def _bonus_task(employees: "DataFrame") -> tuple[float | None, list[Employee]]
    # average = average_bonus(employees, BONUS_STATE)
    # return average, ([] if average is None else bonus_above(employees, BONUS_STATE, BONUS_DEPARTMENT, average))
```

`raised_employees = seniors(employees).count()`. `total_salary_after_raise = total_salary(with_raised_salary(employees))`.

Why `save_seniors` uses `coalesce(1)`: it writes one `part-*.csv` (plus `_SUCCESS`, and `.crc` files on the local
file system), which is easy to open. `overwrite` makes a second run work; the course code's default mode
(`errorifexists`) fails on a rerun.

### 5.7 `employee_df/report.py`

```python
def format_report(report: EmployeeReport) -> str
```

Exact output: sections separated by one blank line, every line ends in `\n`, no trailing whitespace. Tables come
from `format_table`. Keys are sorted A→Z, except the salary-range table, which keeps the report's task-7 order, and
the bonus table, which keeps `employee_id` order. The matrix's columns are the sorted departments found in
`employees_per_state_and_department`, its rows the sorted states, and a missing pair shows `0`. The bonus table uses
`left_aligned=2` (ID and Name). `average_bonus` prints with 2 decimals, or `-` when it is `None`. An empty
department list prints `(none)` after the colon. The texts `NY`, `Finance`, `+500` and `45` come from the
`rules.py` constants. Example (real data, verified with a plain-Python render of this exact layout):

```
Employees: 1000
Departments (6): Accounts, Finance, HR, Marketing, Purchasing, Sales

Employees by department
Department  Employees
Accounts          162
Finance           162
HR                171
Marketing         170
Purchasing        166
Sales             169

Employees by state
State  Employees
AK           209
CA           205
LA           205
NY           173
WA           208

Employees by state and department
State  Accounts  Finance  HR  Marketing  Purchasing  Sales
AK           37       37  25         42          30     38
CA           35       35  28         33          32     42
LA           29       29  41         26          45     35
NY           34       31  30         30          21     27
WA           27       30  47         39          38     27

Salary range by department (ascending by max, then min)
Department  Min salary  Max salary
Accounts          1007        9890
Finance           1006        9899
Marketing         1031        9974
HR                1013        9982
Sales             1103        9982
Purchasing        1105        9985

Average bonus in NY: 1251.35
Finance employees in NY with a bonus above it: 17
ID    Name                   Bonus
1035  Vivan Sifford           1261
1073  Herder Gallman          1402
1082  Nena Rocha              1647
1087  Leif Lemaster           1782
1100  Ellingsworth Melissia   1358
1127  Escoto Gilma            1285
1161  Georgeanna Laub         1679
1175  Durio Tenenbaum         1684
1180  Juliana Grigg           1617
1215  Tiffani Benz            1969
1220  Nitz Ilana              1342
1342  Phylicia Antonina       1857
1414  Durio Janey             1733
1660  Melissia Jere           1533
1737  Yukiko Kreamer          1332
1738  Nena Kensinger          1610
1815  Antonina Ilana          1718

Salary raise (+500 when age > 45): 166 employees
Total salary: 5329944 -> 5412944
```

Empty report (header-only file):

```
Employees: 0
Departments (0): (none)

Employees by department
(none)

Employees by state
(none)

Employees by state and department
(none)

Salary range by department (ascending by max, then min)
(none)

Average bonus in NY: -
Finance employees in NY with a bonus above it: 0
(none)

Salary raise (+500 when age > 45): 0 employees
Total salary: 0 -> 0
```

Private helpers, one per section (for example `_summary_lines`, `_count_table`, `_matrix_lines`,
`_salary_range_lines`, `_bonus_lines`, `_raise_lines`), keep each function under the complexity limit. Values are
rendered with `str(int)` and `f"{x:.2f}"`.

### 5.8 `employee_df/__main__.py`

```python
APP_NAME = "employee-df"

def main(argv: Sequence[str] | None = None) -> int
    # argparse (prog=APP_NAME): positional "path" (help: path to OfficeDataProject.csv);
    #   option "--output" (metavar DIR, default None, help: directory to save employees older than SENIOR_AGE as CSV)
    #   bad args -> argparse exits 2
    # if not Path(path).is_file(): stderr "error: input file not found: {path}\n"; return 1   (no Spark started)
    # spark = create_spark_session(APP_NAME)
    # try:
    #     employees = load_employees(spark, path)
    #     sys.stdout.write(format_report(build_report(employees)))
    #     if output is not None:
    #         save_seniors(employees, output)
    #         sys.stdout.write(f"Saved employees older than {SENIOR_AGE} to {output}\n")
    # finally: spark.stop()
    # return 0

if __name__ == "__main__":
    raise SystemExit(main())
```

Usage: `uv run python -m pyspark_aws_projects.employee_df data/OfficeDataProject.csv [--output out/seniors]`.

## 6. Error contract and edge cases (Spark 4.3 behavior verified 2026-12-14)

| Input | Behavior |
|---|---|
| Header line | skipped by `header=True` (column names come from the schema, not the header) |
| CRLF line endings, blank lines, whitespace-only lines | read correctly; blank and whitespace-only lines are skipped |
| Header-only or empty file | 0 rows: `total_employees=0`, all collections empty, `average_bonus=None`, totals `0`; report as in §5.7 |
| Non-integer in an int column, too few or too many fields | `FAILFAST` raises on the first action, as `py4j.protocol.Py4JJavaError`, whose message contains `MALFORMED_RECORD_IN_PARSING` and the bad value. It propagates (the CLI exits with a traceback after `spark.stop()`) |
| Empty numeric field | loads as `null` (FAILFAST doesn't reject it). `raised_salary` returns the null unchanged, and `sum`/`avg`/`min`/`max` skip nulls |
| Empty `department`/`state` | `null`, grouped under the key `BLANK` (`"(blank)"`) in every converter |
| Other nulls in a task-8 employee (id, name, salary, age) | kept as `None` in `Employee` (the types don't claim it) and rendered as `None`. The real data has none |
| `age == 45` | no raise, not saved. `46` → raised and saved |
| `bonus == average` | not listed (strict `>`) |
| A state with no rows | `average_bonus=None`, empty bonus list, no task-8 filter run |
| `--output` dir exists | overwritten |
| `--output` on Windows without `HADOOP_HOME`/winutils | Spark raises `HADOOP_HOME and hadoop.home.dir are unset` (setup in §8.4) |
| Missing input file (CLI) | stderr `error: input file not found: <path>`, exit 1, Spark not started |
| Missing CLI argument | argparse usage error, exit 2 |

## 7. Testing

### 7.1 Layout

```
tests/
├── shared/
│   ├── constants.py                               + employee reference answers (§9) and the sample set (§7.4)
│   └── factories/employee.py                      EmployeeFactory
├── unit/pyspark_aws_projects/
│   ├── common/table_test.py
│   └── employee_df/
│       ├── conftest.py                            `frame` (MagicMock DataFrame), `functions` (patched sf)
│       ├── rules_test.py
│       ├── rows_test.py
│       ├── analysis_test.py
│       ├── report_test.py
│       └── main_test.py
└── integration/
    ├── conftest.py                                + `employee_csv` and `local_writes` fixtures
    ├── common_table_student_rdd_report_test.py    format_table ↔ student_rdd report
    ├── employee_df_schema_spark_test.py           EMPLOYEE_SCHEMA ↔ Spark CSV reader
    ├── employee_df_analysis_spark_test.py         analysis ↔ Spark on factory-built CSVs
    ├── employee_df_reference_data_test.py         analysis ↔ Spark on data/OfficeDataProject.csv (skips if absent)
    ├── employee_df_writer_filesystem_test.py      save_seniors ↔ local file system
    └── employee_df_cli_subprocess_test.py         CLI ↔ Python subprocess
```

Every test file basename is unique across the tree. Delete `tests/unit/pyspark_aws_projects/employee_df/.gitkeep`.
Schema and models have no logic. They're covered through the tests that use them, with no test file of their own
(the same as `student_rdd/models.py`).

**Why `common_table_student_rdd_report_test.py` exists:** CI gates **integration** coverage per project at 95%, and
`common` runs only `tests/integration/common_*_test.py`. Without this file, `common/table.py` has no integration
coverage and the `common` gate fails. It is a real pair: project 1's report rendered through the shared table.

### 7.2 Test helpers (exact)

**`tests/shared/factories/employee.py`**

```python
_DEFAULT = Employee(
    employee_id=1000, employee_name="Nitz Leif", department="Marketing", state="CA", salary=6131, age=26, bonus=543
)


class EmployeeFactory:
    @staticmethod
    def build(**overrides: Any) -> Employee:
        return replace(_DEFAULT, **overrides)

    @staticmethod
    def build_line(**overrides: Any) -> str:
        """CSV line in schema column order; a None field becomes an empty field."""
        employee = EmployeeFactory.build(**overrides)
        return ",".join("" if value is None else str(value) for value in astuple(employee))

    @staticmethod
    def build_row(**overrides: Any) -> Row:
        return Row(**asdict(EmployeeFactory.build(**overrides)))
```

**`tests/unit/pyspark_aws_projects/employee_df/conftest.py`**

```python
@pytest.fixture
def frame(mocker: MockerFixture) -> MagicMock:
    return mocker.MagicMock(name="employees")


@pytest.fixture
def functions(mocker: MockerFixture) -> MagicMock:
    return mocker.patch.object(analysis, "sf")
```

Unit tests pass `frame` as the DataFrame (`cast("DataFrame", frame)` where mypy needs it). They set the terminal
`collect.return_value` to real `Row`s, from `EmployeeFactory.build_row(...)` or literal `Row(department=..., count=...)`
when the column names are what's being tested. Then they assert the converted result and the key calls
(`frame.groupBy.assert_called_once_with(DEPARTMENT)` and so on). A comparison like `sf.col(STATE) == state` on a
mock collapses to `False`, so unit tests don't assert filter expressions. Integration tests prove those.

**`tests/integration/conftest.py`** (additions):

```python
@pytest.fixture
def employee_csv(tmp_path: Path) -> Callable[[Sequence[str]], Path]:
    """Write HEADER plus the given lines to a CSV in tmp_path and return its path."""

@pytest.fixture
def local_writes() -> None:
    """Skip on Windows when HADOOP_HOME is unset: Spark can't write files there without winutils."""
    # if sys.platform == "win32" and not os.environ.get("HADOOP_HOME"): pytest.skip(...)
```

### 7.3 What each test file must cover

- **table_test**: no rows → `["(none)"]`. First column left, others right (`left_aligned=1` default).
  `left_aligned=2` left-aligns two columns. Widths follow the longest cell, header included. A left-aligned last
  column leaves no trailing spaces. A row of the wrong length raises `ValueError` (from `zip(strict=True)`).
- **rules_test**: `raised_salary` at ages 44/45/46 → unchanged/unchanged/+500. `None` age → salary unchanged. `None`
  salary → `None`.
- **rows_test**: every converter. Order is kept (`to_values`, `to_salary_ranges`, `to_employees`). A null key maps
  to `BLANK` in each keyed converter. `to_counts` reads the `count` column, not `tuple.count`. `single_value`
  returns `None` for a `Row` holding `None`. `to_employees` round-trips `EmployeeFactory.build_row` →
  `EmployeeFactory.build`. Empty input → empty result.
- **analysis_test**: for each wrapper, the key calls with the right column constants, the converter applied to the
  collected rows, and `load_employees` passing `EMPLOYEE_SCHEMA`, `header`, `FAILFAST` and the path.
  `total_salary` of a `None` sum → `0`. `save_seniors` ends in
  `.coalesce(1).write.mode("overwrite").option("header", True).csv(path)`. `raised_salary_udf.func is raised_salary`,
  `returnType == IntegerType()`, `evalType == PythonEvalType.SQL_BATCHED_UDF`. `build_report` caches, fills every
  field, and skips `bonus_above` when the average is `None` (patch the module's own wrappers with
  `mocker.patch.object(analysis, ...)`).
- **report_test**: `format_report(EMPLOYEE_SAMPLE_REPORT)` equals the exact §7.4 string. The exact empty-report
  string (§5.7).
  2-decimal rounding of the average. Count keys sorted even when inserted unsorted. The salary-range and bonus
  tables keep the given order. A missing matrix pair prints `0`. No trailing whitespace anywhere.
- **main_test** (patch `create_spark_session`, `load_employees`, `build_report`, `save_seniors` in the `__main__`
  module): success prints the report, returns 0, and stops Spark. `--output` saves and prints the saved line after
  the report. Without `--output`, `save_seniors` isn't called. `build_report` raises → `stop()` still called and
  the error propagates. Missing file → exit 1, stderr message, no Spark. No args → `SystemExit` 2.
  `sys.argv` default.
- **common_table_student_rdd_report_test**: `format_report(STUDENT_REFERENCE_REPORT)` equals the exact example in
  `specs/student-rdd/SPEC.md` §5.6 (copy the string in).
- **employee_df_schema_spark_test**: a CSV of `HEADER` plus `build_line` rows (one with a `None` field), read with
  `EMPLOYEE_SCHEMA`, `header=True`, `mode=FAILFAST`, gives each employee's field values via `row.asDict()`.
- **employee_df_analysis_spark_test** (one session-scoped Spark, few jobs):
  - **Full report:** write `EMPLOYEE_SAMPLE` (§7.4) to a CSV with `build_line`, in the listed order.
    `build_report` on it must equal `EMPLOYEE_SAMPLE_REPORT`, compared with `==` (the average is exactly 1500.0).
  - **CSV shapes:** a CRLF + blank-line file → `count_employees`. A header-only file → `count_employees == 0`,
    `average_bonus(..., "NY") is None` and `total_salary == 0`.
  - **Malformed rows:** a bad-integer row and a 5-field row → `pytest.raises(Exception,
    match="MALFORMED_RECORD_IN_PARSING")`.
  - **Empty salary field:** `with_raised_salary` keeps the null, which proves the UDF's null path in a real
    worker. `total_salary` skips it.
  - If any Spark behavior differs from §6, stop and report.
- **employee_df_reference_data_test**: skips when `data/OfficeDataProject.csv` is missing. Compares every report
  field with the §9 constants; `pytest.approx(abs=0.005)` for the average.
- **employee_df_writer_filesystem_test** (uses `local_writes`):
  - `save_seniors` writes exactly one `part-*.csv` whose first line is `HEADER`.
  - Reading it back with `load_employees` gives exactly the age > 45 rows (45 excluded, 46 included) with
    **unchanged** salaries.
  - A second save to the same dir succeeds (overwrite) with the same row count.
- **employee_df_cli_subprocess_test**:
  - A factory CSV → exit 0, `Employees: N` in stdout, and no `[Stage`/`psutil` in stderr.
  - Missing path → exit 1 and the stderr message.
  - `--output` (uses `local_writes`) → exit 0, the `Saved employees older than 45 to …` line, and the directory
    has a `part-*.csv`.

The writer and CLI tests also use `EMPLOYEE_SAMPLE`. Its seniors are ids 1001, 1006 and 1007 (1002 is exactly 45),
saved with their original salaries 6000, 2000 and 5000.

### 7.4 Hand-computed sample set (verified with plain Python 2026-12-14)

Eight employees, each built for one edge case. They live in `tests/shared/constants.py` as
`EMPLOYEE_SAMPLE: list[Employee]` (each one `EmployeeFactory.build(...)` with every field given) and
`EMPLOYEE_SAMPLE_REPORT: EmployeeReport`. The unit `report_test` (session 6) and the integration tests (session 7)
share them. **Keep the list order.** The CSV lists 1007 before 1003, which proves the `employee_id` ordering.

| employee_id | employee_name | department | state | salary | age | bonus | Why it's there |
|---|---|---|---|---|---|---|---|
| 1005 | Ann Lee | Finance | NY | 3000 | 30 | 700 | NY Finance, bonus below the average |
| 1002 | Bob Ray | Finance | NY | 4000 | 45 | 1500 | bonus **equal** to the NY average (excluded); age exactly 45 (no raise) |
| 1007 | Cid Fox | Finance | NY | 5000 | 46 | 1800 | listed; age 46 (raised); listed before 1003 in the CSV |
| 1003 | Dan Cho | Finance | NY | 3500 | 28 | 1600 | listed |
| 1001 | Dee Kim | HR | NY | 6000 | 50 | 1900 | above the average but wrong department; HR max 6000 |
| 1004 | Eve Poe | Finance | CA | 6000 | 25 | 2000 | above the average but wrong state; Finance max 6000 ties HR |
| 1006 | Fay Orr | HR | CA | 2000 | 46 | 600 | HR min 2000 < Finance min 3000, so HR sorts first (against A→Z) |
| 1008 | Gus Ivy | Sales | CA | 4500 | 40 | 800 | Sales max 4500 is the lowest, so it sorts first; no NY/Sales pair (matrix `0`) |

`EMPLOYEE_SAMPLE_REPORT`:

| Field | Value |
|---|---|
| total_employees | 8 |
| departments | `["Finance", "HR", "Sales"]` |
| employees_per_department | `{"Finance": 5, "HR": 2, "Sales": 1}` |
| employees_per_state | `{"CA": 3, "NY": 5}` |
| employees_per_state_and_department | `{("CA", "Finance"): 1, ("CA", "HR"): 1, ("CA", "Sales"): 1, ("NY", "Finance"): 4, ("NY", "HR"): 1}` |
| salary_ranges | `[SalaryRange("Sales", 4500, 4500), SalaryRange("HR", 2000, 6000), SalaryRange("Finance", 3000, 6000)]` |
| average_bonus | `1500.0` (7500 / 5 NY employees) |
| bonus_above_average | the 1003 and 1007 `Employee`s, in that order |
| raised_employees | 3 (1001, 1006, 1007) |
| total_salary | 34000 |
| total_salary_after_raise | 35500 |

`format_report(EMPLOYEE_SAMPLE_REPORT)`:

```
Employees: 8
Departments (3): Finance, HR, Sales

Employees by department
Department  Employees
Finance             5
HR                  2
Sales               1

Employees by state
State  Employees
CA             3
NY             5

Employees by state and department
State  Finance  HR  Sales
CA           1   1      1
NY           4   1      0

Salary range by department (ascending by max, then min)
Department  Min salary  Max salary
Sales             4500        4500
HR                2000        6000
Finance           3000        6000

Average bonus in NY: 1500.00
Finance employees in NY with a bonus above it: 2
ID    Name     Bonus
1003  Dan Cho   1600
1007  Cid Fox   1800

Salary raise (+500 when age > 45): 3 employees
Total salary: 34000 -> 35500
```

## 8. Tooling and repo changes

1. No new dependencies. PySpark 4.3 is already in the `spark` group.
2. `.github/projects.json`: add `"employee_df": { "groups": ["spark"], "depends_on": ["common"] }` in the first
   session that adds `employee_df` tests. `select_projects_test` requires a listed project to have both unit and
   integration test files, and an unlisted project to have none, so that session also adds the first integration
   test (`employee_df_schema_spark_test`, §7.3).
3. No settings class and no env vars read by the code, so no `.env.example`. `HADOOP_HOME` is an OS-level
   prerequisite, not a setting.
4. **Windows file writes:** Spark needs `winutils.exe` + `hadoop.dll` and `HADOOP_HOME`. On the owner's machine
   (installed 2026-12-14): cdarlint `hadoop-3.3.6` binaries in `C:\Users\Lenovo\hadoop\bin`, user env
   `HADOOP_HOME=C:\Users\Lenovo\hadoop`, and that `bin` folder on the user `PATH`. Verified with PySpark 4.3
   (bundled Hadoop client 3.5.0) writing and overwriting a CSV. Linux CI needs nothing.
5. CI already installs Java for projects in the `spark` group. No workflow change.

## 9. Reference answers (real `OfficeDataProject.csv`, plain Python and Spark prototype agree, 2026-12-14)

| Task | Value |
|---|---|
| 1 | 1000 |
| 2, 3 | 6: Accounts, Finance, HR, Marketing, Purchasing, Sales |
| 4 | Accounts 162, Finance 162, HR 171, Marketing 170, Purchasing 166, Sales 169 |
| 5 | AK 209, CA 205, LA 205, NY 173, WA 208 |
| 6 | the 30 counts in the §5.7 matrix (AK/Accounts 37 … WA/Sales 27) |
| 7 | Accounts (1007, 9890), Finance (1006, 9899), Marketing (1031, 9974), HR (1013, 9982), Sales (1103, 9982), Purchasing (1105, 9985), in this order |
| 8 | NY average bonus 1251.3468208092486. 17 employees (of 31 NY Finance): ids 1035, 1073, 1082, 1087, 1100, 1127, 1161, 1175, 1180, 1215, 1220, 1342, 1414, 1660, 1737, 1738, 1815 |
| 9 | 166 raised (`>= 45` would give 216; 50 employees are exactly 45). Total salary 5329944 → 5412944 |
| 10 | 166 rows saved |

## 10. Docs to update

- `src/pyspark_aws_projects/employee_df/README.md`: Status → implemented, run command, pointer to this spec.
- `data/README.md`: "For `employee_df`: copy `OfficeDataProject.csv` from `Code/03-Spark DFs/`".
- Root `README.md`: `employee_df` implemented. Writing files (`--output`, the writer tests) on Windows needs
  winutils + `HADOOP_HOME`, and those tests skip without it. The reference test skips without
  `data/OfficeDataProject.csv`.
