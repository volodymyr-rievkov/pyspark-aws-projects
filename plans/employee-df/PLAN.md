# employee-df: plan

Spec: `specs/employee-df/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from `EmployeeFactory.build(...)`/`build_line`/
  `build_row`, `mocker.patch.object` only, fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1 (no `first()`/`take()`/`show()`, `sf` alias, column constants, `row["count"]`, UDF with
  `useArrow=False`, no `print`).
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or a library behaves differently, stop and report
  (spec-drift rule in `docs/AI_WORKFLOW.md`).
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and
  `uv run pytest -m integration` when the session touches integration tests or Spark-facing code.
- Integration runs on Windows need a terminal opened **after** 2026-12-14's `HADOOP_HOME` setup (SPEC §8.4).
  Otherwise the writer tests skip; that's expected but must be reported.
- One commit per session. commitlint rules: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, scope
  required (`employee-df`, or `common` for session 1), subject 10–100 chars with no trailing period, body ≥ 30 chars
  after a blank line. End the body with the attribution trailer given by the harness.
- Tick **Done** only. **Approved** is the human's.

### Session report (return this at the end of each session)

```
Session N: <title>
- Commit: <sha> <subject>
- Tests added/changed: <files and cases>; seen failing first: yes/no (+ the failure reason)
- Gates: pre-commit <ok/fail>, unit <passed/total, coverage %>, integration <passed/total/skipped or n/a>
- Deviations from SPEC/PLAN: <none | details>
- Open issues / risks: <none | details>
```

---

## analysis

Branch: `feat/employee-df-analysis` (base `master`). Sessions run in order; each depends on the previous one.

### Session 1: Shared table layout in `common`
- Goal: move the table layout out of `student_rdd/report.py` into `common/table.py` (SPEC §5.1), adding the
  `left_aligned` parameter, with project 1's output unchanged.
- Files to touch: `src/pyspark_aws_projects/common/table.py`, `src/pyspark_aws_projects/student_rdd/report.py`,
  `tests/unit/pyspark_aws_projects/common/table_test.py`,
  `tests/integration/common_table_student_rdd_report_test.py`.
- Tests to write first (red): every `table_test` case in SPEC §7.3 (fails: module missing). The integration test
  `format_report(STUDENT_REFERENCE_REPORT)` == the `specs/student-rdd/SPEC.md` §5.6 example string. It passes
  before the refactor. Prove it can fail by changing one expected digit, watching it fail, then restoring it, and
  say so in the report.
- Steps: (1) red `table_test`; (2) write `format_table`; (3) switch `student_rdd/report.py` to it and delete
  `_table`, `_align`, `EMPTY`, `GAP` there; (4) run `student_rdd`'s existing `report_test.py` **unchanged**, which
  must stay green (regression proof).
- Acceptance criteria: 100% unit coverage of `common/table.py` and `student_rdd/report.py`. No existing test edited.
  `uv run pytest -m integration tests/integration/common_*_test.py --cov=src/pyspark_aws_projects/common` ≥ 95%.
  CLI output on `data/StudentData.csv` is byte-identical to before (compare against the student SPEC §5.6 example).
- Out of scope: any `employee_df` code.
- [x] Done
- [ ] Approved

### Session 2: Schema, models, rules and the employee factory
- Goal: the pure foundation: SPEC §5.2 (`schema.py`), §5.3 (`Employee`, `SalaryRange` only), §5.4 (`rules.py`)
  the factory (SPEC §7.2) and the CI registration (SPEC §8.2), which needs a first integration test.
- Files to touch: `src/pyspark_aws_projects/employee_df/schema.py`, `src/pyspark_aws_projects/employee_df/models.py`,
  `src/pyspark_aws_projects/employee_df/rules.py`, `tests/shared/factories/employee.py`,
  `tests/unit/pyspark_aws_projects/employee_df/rules_test.py` (delete the `.gitkeep` in that dir),
  `.github/projects.json`, `tests/integration/employee_df_schema_spark_test.py`.
- Tests to write first (red): `rules_test`: `raised_salary` at ages 44/45/46 → unchanged/unchanged/+`RAISE_AMOUNT`
  (parametrized). `age=None` → salary unchanged. `salary=None` → `None`. Ages and salaries come from
  `EmployeeFactory.build(...)` fields where natural.
- Acceptance criteria: 100% unit coverage of `rules.py` and `models.py`. `rules.py` doesn't import `pyspark`.
  `HEADER` equals the real file's header line (SPEC §2), checked by reading. `schema.py` has no test of its own
  (SPEC §7.1); its unit coverage is reached in Session 4. `select_projects_test` passes (the `employee_df` entry
  exists with `depends_on: ["common"]`). Integration test `employee_df_schema_spark_test` (schema × Spark CSV
  reader): a temp CSV made of `HEADER` plus `EmployeeFactory.build_line(...)` lines, read with
  `spark.read.schema(EMPLOYEE_SCHEMA)`, `header=True`, `mode=FAILFAST`, gives the factory's field values per row
  (`row.asDict()`), including a `None` field. It exercises existing code, so prove it can fail by breaking one
  expected value, then restore it.
- Out of scope: `EmployeeReport`, converters, Spark.
- [x] Done
- [ ] Approved

### Session 3: Row converters
- Goal: SPEC §5.5 (`rows.py`).
- Files to touch: `src/pyspark_aws_projects/employee_df/rows.py`,
  `tests/unit/pyspark_aws_projects/employee_df/rows_test.py`.
- Tests to write first (red): every `rows_test` case in SPEC §7.3. In particular: null key → `BLANK` in
  `to_values`, `to_counts`, `to_pair_counts` and `to_salary_ranges`. `Row(department="HR", count=3)` → `{"HR": 3}`
  (proves `row["count"]`, not `tuple.count`). Order kept. Empty input → empty result.
  `to_employees([EmployeeFactory.build_row(...)]) == [EmployeeFactory.build(...)]`.
  `single_value([Row(x=None)]) is None`.
- Acceptance criteria: 100% coverage of `rows.py`. Each function's complexity ≤ 5. No `SparkSession` needed to run
  the tests.
- Out of scope: DataFrame wrappers.
- [x] Done
- [ ] Approved

### Session 4: Loading and the grouping wrappers (tasks 1–7)
- Goal: SPEC §5.6 `load_employees`, `count_employees`, `department_names`, `employees_per_department`,
  `employees_per_state`, `employees_per_state_and_department`, `salary_ranges_by_department`.
- Files to touch: `src/pyspark_aws_projects/employee_df/analysis.py`,
  `tests/unit/pyspark_aws_projects/employee_df/conftest.py` (`frame`, `functions`, SPEC §7.2),
  `tests/unit/pyspark_aws_projects/employee_df/analysis_test.py`, `pyproject.toml` (add `--import-mode=importlib` to
  pytest `addopts`, so `analysis_test.py` doesn't collide with `student_rdd`'s; SPEC §7.1).
- Tests to write first (red): `load_employees` chains `read.schema(EMPLOYEE_SCHEMA)`, `option("header", True)`,
  `option("mode", "FAILFAST")` and `csv(path)`, and returns the result. For each grouping wrapper, set the terminal
  `collect.return_value` to `Row`s and assert the converted result plus the grouping call with the schema
  constants. `department_names` asserts `select(DEPARTMENT)`, `dropDuplicates([DEPARTMENT])` and
  `orderBy(DEPARTMENT)`. `salary_ranges_by_department` asserts `groupBy(DEPARTMENT)`, and that `sf.min`/`sf.max`
  got `SALARY` and were aliased to `MIN_SALARY`/`MAX_SALARY` (with the `functions` fixture).
- Acceptance criteria: 100% coverage of the functions added and of `schema.py`. Only `sf`, never `F`. No `first()`/`take()`/`show()`.
  mypy is clean with the `MagicMock` → `cast("DataFrame", ...)` pattern. If that cast pattern fails mypy or ruff,
  stop and report.
- Out of scope: tasks 8–10, `build_report`, real Spark.
- [x] Done
- [ ] Approved

### Session 5: Bonus filter, the salary UDF and the senior writer (tasks 8–10)
- Goal: SPEC §5.6 `raised_salary_udf`, `average_bonus`, `bonus_above`, `with_raised_salary`, `total_salary`,
  `seniors`, `save_seniors`.
- Files to touch: `src/pyspark_aws_projects/employee_df/analysis.py`,
  `tests/unit/pyspark_aws_projects/employee_df/analysis_test.py`.
- Tests to write first (red):
  - **UDF definition:** `raised_salary_udf.func is raised_salary`, `.returnType == IntegerType()`, and
    `.evalType == PythonEvalType.SQL_BATCHED_UDF`.
  - **Task 8:** `average_bonus` returns `single_value` of the collected rows, including `None`. `bonus_above`
    converts the collected rows with `to_employees` and orders by `EMPLOYEE_ID`.
  - **Task 9:** `with_raised_salary` calls `withColumn(SALARY, <udf result>)`; patch the module's
    `raised_salary_udf` and assert it got `sf.col(AGE)` and `sf.col(SALARY)`. `total_salary` returns the sum, or
    `0` when it is `None`.
  - **Task 10:** `seniors` filters once. `save_seniors` ends in
    `.coalesce(1).write.mode("overwrite").option("header", True).csv(path)` on the filtered frame.
- Acceptance criteria: 100% coverage of `analysis.py` so far. Importing `analysis` emits no warning (check with
  `pytest -W error::UserWarning` on this test file).
- Out of scope: `build_report`, real Spark.
- [ ] Done
- [ ] Approved

### Session 6: Report model, build_report and formatting
- Goal: `EmployeeReport` (SPEC §5.3), `build_report` + `_bonus_task` (SPEC §5.6), `format_report` (SPEC §5.7).
- Files to touch: `src/pyspark_aws_projects/employee_df/models.py`,
  `src/pyspark_aws_projects/employee_df/analysis.py`, `src/pyspark_aws_projects/employee_df/report.py`,
  `tests/unit/pyspark_aws_projects/employee_df/analysis_test.py`,
  `tests/unit/pyspark_aws_projects/employee_df/report_test.py`, `tests/shared/constants.py` (add `EMPLOYEE_SAMPLE`
  and `EMPLOYEE_SAMPLE_REPORT` exactly as in SPEC §7.4).
- Tests to write first (red):
  - **`build_report`:** patch each wrapper in `analysis` with `mocker.patch.object`. It calls `cache()` and maps
    every wrapper's result into the right field. `raised_employees` comes from `seniors(...).count()`.
    `total_salary_after_raise` comes from `total_salary(with_raised_salary(...))`. With `average_bonus` → `None`,
    `bonus_above` is **not** called and the list is `[]`.
  - **`format_report`:** `format_report(EMPLOYEE_SAMPLE_REPORT)` equals the SPEC §7.4 string, copied verbatim.
    The exact empty-report string from SPEC §5.7. `1251.3468…` → `1251.35`. Count keys inserted unsorted print sorted. No trailing
    whitespace.
- Acceptance criteria: 100% unit coverage across `employee_df`. Every function ≤ 40 lines and complexity ≤ 5.
  Output format matches SPEC §5.7 byte for byte.
- Out of scope: CLI, real Spark.
- [ ] Done
- [ ] Approved

### Session 7: Integration tests against real Spark and the file system
- Goal: prove the semantics on real Spark (SPEC §7.3: `employee_df_analysis_spark_test`,
  `employee_df_reference_data_test`, `employee_df_writer_filesystem_test`).
- Files to touch: `tests/integration/conftest.py` (`employee_csv`, `local_writes`, SPEC §7.2),
  `tests/integration/employee_df_analysis_spark_test.py`, `tests/integration/employee_df_reference_data_test.py`,
  `tests/integration/employee_df_writer_filesystem_test.py`, `tests/shared/constants.py` (SPEC §9 values, e.g.
  `EMPLOYEE_REFERENCE_*` constants; store the 17 task-8 ids, not 17 `Employee` objects).
- Tests to write first: these exercise already-written code, so they may pass immediately. To prove they can fail,
  temporarily break one expected value per file, see it fail, then restore it, and say so in the report. Cases:
  every bullet in SPEC §7.3 for the three files. Keep Spark jobs few: one full `build_report` on `EMPLOYEE_SAMPLE`
  (expected: `EMPLOYEE_SAMPLE_REPORT`, SPEC §7.4; don't recompute it), single wrappers for the other cases.
- Acceptance criteria: `uv run pytest -m integration --cov` is green. Locally, with `data/OfficeDataProject.csv`
  copied (SPEC §2), the reference test **runs and passes**; without the file it skips. With `HADOOP_HOME` set, the
  writer test **runs and passes** on Windows. Integration coverage of `rules`, `rows` and `analysis` ≥ 95%, which
  confirms coverage sees the UDF running in Python workers.
- Out of scope: CLI. Any change to `src/` (if a test reveals a bug, stop and report).
- [ ] Done
- [ ] Approved

### Session 8: CLI entry point and docs
- Goal: `python -m pyspark_aws_projects.employee_df <csv> [--output DIR]` (SPEC §5.8) plus the doc updates
  (SPEC §10).
- Files to touch: `src/pyspark_aws_projects/employee_df/__main__.py`,
  `tests/unit/pyspark_aws_projects/employee_df/main_test.py`,
  `tests/integration/employee_df_cli_subprocess_test.py`, `src/pyspark_aws_projects/employee_df/README.md`,
  `data/README.md`, `README.md`.
- Tests to write first (red): the `main_test` cases in SPEC §7.3, then the subprocess tests: a factory CSV gives
  exit 0 and `Employees: N`; a missing path gives exit 1 and the stderr message; `--output` (with `local_writes`)
  gives the saved line and a `part-*.csv` in the dir.
- Acceptance criteria: all gates green. `uv run pytest -m unit --cov` = 100%. `uv run pytest -m integration --cov`
  ≥ 95% over all of `src`. Locally, `uv run python -m pyspark_aws_projects.employee_df data/OfficeDataProject.csv`
  prints exactly the SPEC §5.7 example. Adding `--output out/seniors` saves 166 rows. Clean up the `out/` folder,
  and don't commit it.
- Out of scope: new features, Spark SQL, a shared CLI helper.
- [ ] Done
- [ ] Approved

### After the block

Stage 5 audit → Stage 7 review (the diff will be well over 150 lines) → Stage 9 PR per `docs/AI_WORKFLOW.md`. The
PR touches `.github/projects.json`, a shared file, so CI runs every project (`common`, `student_rdd`,
`employee_df`). Confirm each project's `coverage-check` passes (unit 100 / integration 95 / combined 100), and in
particular that `common` still meets 95% integration coverage with `table.py` added.
