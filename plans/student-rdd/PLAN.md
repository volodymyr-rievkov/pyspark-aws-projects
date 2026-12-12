# student-rdd: plan

Spec: `specs/student-rdd/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from `StudentFactory.build(...)`, `mocker.patch.object`
  only, fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1 (no `first()`/`take()`, no lambdas in wrappers, no `print`).
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or a library behaves differently, stop and report.
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and
  `uv run pytest -m integration` once integration tests exist.
- One commit per session. commitlint rules: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, scope
  required (e.g. `student-rdd`), subject 10–100 chars with no trailing period, body ≥ 30 chars after a blank line.
  End the body with the attribution trailer given by the harness.
- Tick **Done** only. **Approved** is the human's.

### Session report (return this at the end of each session)

```
Session N: <title>
- Commit: <sha> <subject>
- Tests added/changed: <files and cases>; seen failing first: yes/no (+ the failure reason)
- Gates: pre-commit <ok/fail>, unit <passed/total, coverage %>, integration <passed/total or n/a>
- Deviations from SPEC/PLAN: <none | details>
- Open issues / risks: <none | details>
```

---

## analysis

Branch: `feat/student-rdd-analysis` (base `master`). Sessions run in order; each depends on the previous one.

### Session 1: Spark toolchain and shared session helper
- Goal: add PySpark and the test/coverage/CI plumbing, plus `create_spark_session` proven with a real local job.
- Files to touch: `pyproject.toml`, `uv.lock` (via `uv add`), `.github/workflows/python-tests.yaml`,
  `src/pyspark_aws_projects/common/__init__.py`, `src/pyspark_aws_projects/common/spark_session.py`,
  `tests/unit/pyspark_aws_projects/common/spark_session_test.py`, `tests/integration/conftest.py`,
  `tests/integration/spark_session_local_spark_test.py`, remove `tests/integration/.gitkeep`.
- Steps: (1) `uv add --group spark "pyspark>=4.3,<4.4"`. Add `default-groups`, `pythonpath` and coverage `patch`
  (SPEC §8.2). Add the setup-java step (SPEC §8.3). (2) TDD the unit tests for SPEC §5.1, then the module. (3) Write
  the integration fixture (SPEC §7.2) and smoke test (SPEC §7.3).
- Tests to write first (red): `spark_session_test.py`: `use_current_python` overwrites the existing value;
  `create_spark_session` wires app name/master/each config pair and returns `getOrCreate()`; default master and no
  config; sets `os.environ["PYSPARK_PYTHON"]`. `spark_session_local_spark_test.py`: `parallelize([1, 2, 3])
  .map(add_one).collect() == [2, 3, 4]`.
- Acceptance criteria: `uv run pytest -m unit --cov` shows 100% for `spark_session.py`.
  `uv run pytest -m integration --cov` passes on Windows even with the owner's global `PYSPARK_PYTHON` set to
  Python 3.12, and shows `spark_session.py` covered. `uv run mypy src tests` is clean (PySpark types resolve).
- Out of scope: any `student_rdd` code.
- [x] Done
- [ ] Approved

### Session 2: Student model and CSV parsing
- Goal: parse CSV lines into `Student` with the SPEC §6 error contract.
- Files to touch: `src/pyspark_aws_projects/student_rdd/models.py` (only `Student` and `MarkRange` for now),
  `src/pyspark_aws_projects/student_rdd/parsing.py`, `tests/shared/factories/student.py` (remove
  `tests/shared/factories/.gitkeep`), `tests/unit/pyspark_aws_projects/student_rdd/parsing_test.py` (remove the
  `.gitkeep` in that dir).
- Tests to write first (red): every parsing case in SPEC §7.3 "parsing_test". Build valid lines with
  `StudentFactory.build_line(...)` and compare against `StudentFactory.build(...)`.
- Acceptance criteria: 100% line+branch coverage of `parsing.py`/`models.py` from unit tests. `parse_line`
  complexity ≤ 5 (ruff C90 passes). The exception message format matches SPEC §5.3 exactly.
- Out of scope: `StudentReport`, aggregations, Spark.
- [x] Done
- [ ] Approved

### Session 3: Pure aggregation functions
- Goal: implement SPEC §5.4.
- Files to touch: `src/pyspark_aws_projects/student_rdd/aggregations.py`,
  `tests/unit/pyspark_aws_projects/student_rdd/aggregations_test.py`.
- Tests to write first (red): one test per function (parametrize where natural). `is_passed` at marks 49/50/51 →
  False/False/True. `merge_ranges((20, 70), (10, 60)) == (10, 70)`. `mean_of((7, 2)) == 3.5`. Students come from
  `StudentFactory.build(...)`.
- Acceptance criteria: 100% coverage of `aggregations.py`. The module doesn't import `pyspark`.
- Out of scope: RDD wrappers.
- [x] Done
- [ ] Approved

### Session 4: RDD wrappers with an in-memory fake
- Goal: implement SPEC §5.5 except `build_report` and test it against `FakeRDD`.
- Files to touch: `tests/unit/mocks.py` (FakeRDD exactly as in SPEC §7.2),
  `src/pyspark_aws_projects/student_rdd/analysis.py`, `tests/unit/pyspark_aws_projects/student_rdd/analysis_test.py`.
- Tests to write first (red): for a hand-computed fixture set, e.g. 5 students across Female/Male and DB/OOP with
  marks including 50 and 51, assert each of the 8 metric functions exactly (averages with `pytest.approx`). An empty
  `FakeRDD` gives `0`, `(0, 0)` and `{}`. `load_students` with
  `sc.textFile.return_value = FakeRDD([HEADER, "", line1, line2])` returns 2 students, with
  `sc.textFile.assert_called_once_with(path)`. Put the student list fixture in
  `tests/unit/pyspark_aws_projects/student_rdd/conftest.py` if more than one test uses it.
- Acceptance criteria: 100% coverage of `analysis.py` (so far). Only the RDD methods listed in SPEC §5.5 are used.
  mypy is clean with the `cast("RDD[Student]", FakeRDD(...))` pattern.
- Out of scope: `build_report`, `StudentReport`, real Spark.
- [ ] Done
- [ ] Approved

### Session 5: Report model, build_report and formatting
- Goal: add `StudentReport`, `build_report` (SPEC §5.5) and `format_report` (SPEC §5.6).
- Files to touch: `src/pyspark_aws_projects/student_rdd/models.py` (add `StudentReport`),
  `src/pyspark_aws_projects/student_rdd/analysis.py` (add `build_report`),
  `src/pyspark_aws_projects/student_rdd/report.py`, `tests/unit/pyspark_aws_projects/student_rdd/analysis_test.py`,
  `tests/unit/pyspark_aws_projects/student_rdd/report_test.py`.
- Tests to write first (red): `build_report` on the Session 4 fixture set equals a fully spelled-out `StudentReport`,
  and `fake.cached is True`. `format_report` on a populated report equals the exact multi-line string (assert the
  whole string). An empty report prints `Students: 0`, `Passed: 0, Failed: 0` and `(none)` on every mapping line.
  Rounding: `59.598958…` → `59.60`. Keys print sorted even when inserted unsorted.
- Acceptance criteria: 100% unit coverage across `student_rdd`. Output format matches SPEC §5.6 byte for byte.
- Out of scope: CLI, real Spark.
- [ ] Done
- [ ] Approved

### Session 6: Integration tests against real Spark
- Goal: prove the wrappers on real Spark (SPEC §7.3, the two `student_rdd_*_spark/reference` files).
- Files to touch: `tests/integration/student_rdd_analysis_spark_test.py`,
  `tests/integration/student_rdd_reference_data_test.py`, `tests/shared/constants.py` (SPEC §9 values as constants,
  e.g. `STUDENT_REFERENCE_REPORT: StudentReport`).
- Tests to write first: these exercise already-written code, so they may pass immediately. To prove they can fail,
  temporarily break one expected value, see the test fail, then restore it, and say so in the report. Cases:
  hand-computed CSV report, blank lines + CRLF file, header-only file → empty report, malformed row →
  `pytest.raises(Exception, match="expected 7 fields")`.
- Acceptance criteria: `uv run pytest -m integration --cov` is green. Locally, with `data/StudentData.csv` copied from
  the course clone (SPEC §2), the reference test **runs and passes**. In its absence it skips. Integration coverage of
  `parsing`, `aggregations` and `analysis` is ≥ 95%, which confirms coverage sees the Spark workers.
- Out of scope: CLI. Any change to `src/` (if a test reveals a bug, stop and report).
- [ ] Done
- [ ] Approved

### Session 7: CLI entry point and docs
- Goal: `python -m pyspark_aws_projects.student_rdd <csv>` (SPEC §5.7) plus the doc updates (SPEC §10).
- Files to touch: `src/pyspark_aws_projects/student_rdd/__main__.py`,
  `tests/unit/pyspark_aws_projects/student_rdd/main_test.py`, `tests/integration/student_rdd_cli_subprocess_test.py`,
  `src/pyspark_aws_projects/student_rdd/README.md`, `data/README.md`, `README.md`.
- Tests to write first (red): the `main_test` cases in SPEC §7.3, then the subprocess test (factory-built CSV in
  `tmp_path` → exit 0 and `Students: N` in stdout; missing path → exit 1 and the stderr message).
- Acceptance criteria: all gates green. `uv run pytest -m unit --cov` = 100%. `uv run pytest -m integration --cov`
  ≥ 95% over all of `src`. Running `uv run python -m pyspark_aws_projects.student_rdd data/StudentData.csv` locally
  prints exactly the SPEC §5.6 example.
- Out of scope: new features, an output-file option.
- [ ] Done
- [ ] Approved

### After the block

Stage 5 audit → Stage 7 review (likely needed; the diff is well over 150 lines) → Stage 9 PR per `docs/AI_WORKFLOW.md`.
In CI, confirm the `coverage-check` job passes (unit 100 / integration 95 / combined 100). The coverage `patch` and
`spark.python.use.daemon=false` settings exist for that job.
