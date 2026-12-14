# streaming: plan

Spec: `specs/streaming/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from `tests/shared/factories/streaming.py`,
  `mocker.patch.object` only, fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1: no `first()`/`take()`/`show()`, the `sf` alias, column constants, public streaming APIs only, the
  full sort order, every started query ended, no `print`.
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or Spark behaves differently, stop and report
  (spec-drift rule in `docs/AI_WORKFLOW.md`).
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and
  `uv run pytest -m integration` when the session touches integration tests or Spark-facing code. A streaming
  query costs about 5 s and a CLI subprocess 10–15 s. Run single files while iterating, and the full suite once
  before committing.
- One commit per session. commitlint rules: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, scope
  `streaming` (Session 5 may use `common`), subject 10–100 chars with no trailing period, body ≥ 30 chars after a
  blank line, body lines ≤ 120 chars. End the body with the attribution trailer given by the harness.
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

## wordcount

Branch: `feat/streaming-wordcount` (base `master`). Sessions run in order; each depends on the previous one.
The branch already has a `docs(als-recommender)` commit (approval ticks). The spec and this plan are committed next,
as a `docs(streaming)` commit.

### Session 1: Schema, models, converter, factory and CI registration
- Goal: the pure foundation. SPEC §5.1 `schema.py`, §5.2 `models.py`, §5.3 `rows.py`, the factory (§7.2), and the
  CI registration (§8.1), which needs a first integration test. Also the four SPEC §5.4 constants in `stream.py`
  (constants only), because the `streaming_spark` fixture imports `SPARK_CONFIG`.
- Files to touch: `src/pyspark_aws_projects/streaming/schema.py`, `src/pyspark_aws_projects/streaming/models.py`,
  `src/pyspark_aws_projects/streaming/rows.py`, `src/pyspark_aws_projects/streaming/stream.py` (constants only),
  `tests/shared/factories/streaming.py`,
  `tests/unit/pyspark_aws_projects/streaming/rows_test.py` (delete the `.gitkeep` there), `.github/projects.json`,
  `tests/integration/conftest.py` (`streaming_spark` only), `tests/integration/streaming_schema_spark_test.py`.
- Tests to write first (red): every `rows_test` case in SPEC §7.3 (they fail because the module is missing).
  `streaming_schema_spark_test` exercises only Spark and the new constant: it's red until `schema.py` exists.
- Acceptance criteria: 100% unit coverage of `rows.py`, which needs no `SparkSession`. `select_projects_test` passes
  with the new entry (`groups: ["spark"]`, `depends_on: ["common"]`). The schema integration test passes and leaves
  `spark.sql.shuffle.partitions` restored after the module (check it with a quick assertion while developing,
  don't commit that check).
- Out of scope: `report.py`, the `stream.py` functions, CLI.
- [x] Done
- [x] Approved

### Session 2: Report
- Goal: SPEC §5.6 `format_report`.
- Files to touch: `src/pyspark_aws_projects/streaming/report.py`,
  `tests/unit/pyspark_aws_projects/streaming/report_test.py`, `tests/shared/constants.py` (`STREAMING_SAMPLE_REPORT`
  exactly as in SPEC §7.4).
- Tests to write first (red): every `report_test` case in SPEC §7.3. Copy the §7.4 expected string verbatim.
- Acceptance criteria: 100% coverage of `report.py`, byte-for-byte match with SPEC §7.4. Complexity ≤ 5 per
  function. Uses `common.table.format_table`; no new table code.
- Out of scope: streaming wrappers, CLI.
- [x] Done
- [x] Approved

### Session 3: Streaming wrappers (unit)
- Goal: SPEC §5.4 `stream.py`: `read_lines`, `count_words`, `count_once`, `watch`, `_complete_writer` (the
  constants already exist from Session 1).
- Files to touch: `src/pyspark_aws_projects/streaming/stream.py`,
  `tests/unit/pyspark_aws_projects/streaming/conftest.py` (`frame`, `functions`, `spark_mock`; SPEC §7.2),
  `tests/unit/pyspark_aws_projects/streaming/stream_test.py`.
- Tests to write first (red): every `stream_test` bullet in SPEC §7.3, including both `finally` paths
  (`dropTempView` after a failing `collect()`, `stop()` after a failing `awaitTermination`) and both checkpoint
  branches of `_complete_writer` (tested through `count_once`/`watch`, not directly).
- Acceptance criteria: 100% unit coverage of `stream.py`. Types imported under `TYPE_CHECKING`. mypy strict is clean
  on the `pyspark.sql.streaming` types with no new `type: ignore`. If it isn't, stop and report.
- Out of scope: real Spark, CLI.
- [x] Done
- [x] Approved

### Session 4: Integration tests against real Structured Streaming
- Goal: prove the semantics (SPEC §7.3: `streaming_stream_spark_test`, `streaming_reference_data_test`).
- Files to touch: `tests/integration/conftest.py` (`text_folder`), `tests/shared/constants.py`
  (`STREAMING_SAMPLE_FILES`, `STREAMING_SAMPLE_COUNTS`, `STREAMING_REFERENCE_COUNTS`),
  `tests/integration/streaming_stream_spark_test.py`, `tests/integration/streaming_reference_data_test.py`.
- Tests to write first: these exercise already-written code, so they may pass immediately. To prove each file can
  fail, temporarily break one expected value per file, see it fail, then restore it, and say so in the report.
- Acceptance criteria: `uv run pytest -m integration --cov` is green. Locally, with `data/streaming/WordData.txt`
  copied (SPEC §10), the reference test **runs and passes**; without it, it skips. Integration coverage of `rows`
  and `stream` is ≥ 95%. Report the wall time of each new file. If any behavior differs from SPEC §3/§6 (the
  checkpoint run 2 result in particular), stop and report.
- Out of scope: CLI. Any change to `src/`: if a test reveals a bug, stop and report.
- [x] Done
- [x] Approved

### Session 5: Shared positive_int and the CLI entry point
- Goal: SPEC §5.7 (move `positive_int` to `common/cli.py`) and §5.8 `__main__.py`.
- Files to touch: `src/pyspark_aws_projects/common/cli.py`, `tests/unit/pyspark_aws_projects/common/cli_test.py`,
  `src/pyspark_aws_projects/als_recommender/__main__.py` (import from `common.cli`, delete the local copy),
  `tests/unit/pyspark_aws_projects/als_recommender/main_test.py` (remove only the moved `positive_int` test),
  `src/pyspark_aws_projects/streaming/__main__.py`, `tests/unit/pyspark_aws_projects/streaming/main_test.py`.
- Tests to write first (red): `cli_test` (red: module missing), then every `main_test` case in SPEC §7.3.
- Acceptance criteria: the moved test case still exists in `cli_test.py` (no test lost), and the als unit tests
  are green and unchanged apart from that move. 100% unit coverage of `common/cli.py` and `streaming/__main__.py`.
  `main` and `_parse_args` each ≤ 40 lines, complexity ≤ 5.
- Out of scope: subprocess tests, docs.
- [x] Done
- [x] Approved

### Session 6: CLI subprocess tests, docs and the manual check
- Goal: SPEC §7.3 `streaming_cli_subprocess_test` and the SPEC §10 doc updates.
- Files to touch: `tests/integration/streaming_cli_subprocess_test.py`,
  `src/pyspark_aws_projects/streaming/README.md`, `data/README.md`, `README.md`.
- Tests to write first (red): the subprocess tests (once run, watch run, missing folder). They're red only if the CLI
  is broken, so prove each can fail by breaking one expected value, then restore it.
- Acceptance criteria: all gates green. `uv run pytest -m unit --cov` = 100%. `uv run pytest -m integration --cov`
  ≥ 95% over all of `src`. **Manual check (owner's machine), report each result:**
  1. `uv run python -m pyspark_aws_projects.streaming data/streaming` prints exactly the SPEC §9 output.
  2. Checkpoint demo: run with `--checkpoint output/checkpoint` twice (the second prints `No new lines…`), add a file
     with `Mic`, and run again (`Mic` is 11). Delete `output/checkpoint` afterwards, and don't commit it.
  3. `--watch --timeout 30`: drop a file into `data/streaming/` while it runs, and see a new `Batch: N` with higher
     counts. Remove that file afterwards.
  4. `--watch` without a timeout, then Ctrl+C: report what happens (clean exit, traceback, or a leftover Java
     process). Report only; don't change code.
- Out of scope: new features, Ctrl+C handling.
- [x] Done
- [x] Approved

### After the block

Stage 5 audit → Stage 7 review (the diff will be well over 150 lines) → Stage 9 PR per `docs/AI_WORKFLOW.md`. The
PR touches `tests/shared/`, `tests/integration/conftest.py` and `.github/projects.json`, which are shared files, so
CI runs every project (`common`, `student_rdd`, `employee_df`, `als_recommender`, `streaming`). Confirm that each
project's `coverage-check` passes (unit 100 / integration 95 / combined 100).
