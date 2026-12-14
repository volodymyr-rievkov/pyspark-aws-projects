# als-recommender: plan

Spec: `specs/als-recommender/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from the `tests/shared/factories/als.py` factories,
  `mocker.patch.object` only, fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1: no `first()`/`take()`/`show()`, the `sf` alias, column constants, no private MLlib members in
  `src/`, `float(...)` on metrics, the full sort order, no `print`.
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or a library behaves differently, stop and report
  (spec-drift rule in `docs/AI_WORKFLOW.md`).
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and
  `uv run pytest -m integration` when the session touches integration tests or Spark-facing code. Spark-heavy
  integration files are slow (the pipeline file takes about 1 min, the CLI file about 1 min, and the reference file
  about 1 min). Run single files with `-k`/a path while iterating, and the full suite once before committing.
- One commit per session. commitlint rules: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, scope
  `als-recommender`, subject 10–100 chars with no trailing period, body ≥ 30 chars after a blank line, body lines
  ≤ 120 chars. End the body with the attribution trailer given by the harness.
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

## pipeline

Branch: `feat/als-recommender-pipeline` (base `master`). Sessions run in order; each depends on the previous one.
The spec and this plan are committed on the branch first, as a `docs(als-recommender)` commit.

### Session 1: numpy group, schemas, models, tuning rules and factories
- Goal: the pure foundation. SPEC §5.1 (the `ml` group), §5.2 `schema.py`, §5.3 `models.py`, §5.4 `tuning.py`, the
  factories (§7.2), `TEST_TUNING`, and the CI registration (SPEC §8.2), which needs a first integration test.
- Files to touch: `pyproject.toml`, `uv.lock` (via `uv add --group ml numpy`, then add `"ml"` to `default-groups`),
  `src/pyspark_aws_projects/als_recommender/schema.py`, `src/pyspark_aws_projects/als_recommender/models.py`,
  `src/pyspark_aws_projects/als_recommender/tuning.py`, `tests/shared/factories/als.py`,
  `tests/shared/constants.py` (`TEST_TUNING`), `tests/unit/pyspark_aws_projects/als_recommender/tuning_test.py`
  (delete the `.gitkeep` there), `.github/projects.json`, `tests/integration/conftest.py` (`als_csvs` only),
  `tests/integration/als_recommender_schema_spark_test.py`.
- Tests to write first (red): every `tuning_test` case in SPEC §7.3. They fail because the module is missing. The
  `GridResult`s come from `GridResultFactory.build(rmse=...)`.
- Acceptance criteria: `uv run python -c "import pyspark.ml.recommendation"` works after a plain `uv sync`. 100% unit
  coverage of `tuning.py`, which doesn't import `pyspark`. `select_projects_test` passes with the new entry
  (`groups: ["spark", "ml"]`, `depends_on: ["common"]`). The schema integration test (SPEC §7.3: ratings with a
  `None` field, a bad-number row on `collect()`) passes. It reads movies with the raw reader options (`load_movies`
  doesn't exist yet), so put the movie-title case in Session 3. It exercises existing code, so prove it can fail
  by breaking one expected value, then restore it. `RATINGS_HEADER`/`MOVIES_HEADER` equal the real files' header
  lines (SPEC §2), checked by reading the files once by hand.
- Out of scope: converters, wrappers, `RecommenderReport` logic.
- [x] Done
- [x] Approved

### Session 2: Converters
- Goal: SPEC §5.5 (`rows.py`).
- Files to touch: `src/pyspark_aws_projects/als_recommender/rows.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/rows_test.py`.
- Tests to write first (red): every `rows_test` case in SPEC §7.3. Build `Param`s with
  `Param(Params._dummy(), RANK, "")` and the metrics as `numpy.float64` (assert `type(result.rmse) is float`).
  Build recommendation rows with `RecommendationFactory.build_row(...)`, including `title=None`.
- Acceptance criteria: 100% coverage of `rows.py`. Complexity ≤ 5 per function. No `SparkSession` needed.
- Out of scope: DataFrame/MLlib wrappers.
- [x] Done
- [x] Approved

### Session 3: Loading, splitting and the tuning wrappers
- Goal: SPEC §5.6 `load_ratings`, `load_movies`, `count_distinct`, `split_ratings`, `build_als`, `build_evaluator`,
  `tune`, `grid_results`.
- Files to touch: `src/pyspark_aws_projects/als_recommender/pipeline.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/conftest.py` (`frame`, `functions`, `ml`; SPEC §7.2),
  `tests/unit/pyspark_aws_projects/als_recommender/pipeline_test.py`,
  `tests/integration/als_recommender_schema_spark_test.py` (add the movies case through `load_movies`).
- Tests to write first (red): the `pipeline_test` bullets for these functions (SPEC §7.3). With the `ml` fixture,
  assert `ml.als` got every keyword of SPEC §5.6, `addGrid` got `als.rank` with `list(tuning.ranks)` and
  `als.regParam` with `list(tuning.reg_params)`, and `ml.cv` got `numFolds` and `seed`. Integration (red until
  `load_movies` exists): `MovieFactory.build_line(title='Movie "Six", Part 2')` loads with the exact title.
- Acceptance criteria: 100% coverage of the functions added and of `schema.py`. The MLlib classes are imported at
  runtime and patched with `mocker.patch.object(pipeline, ...)`; model types only under `TYPE_CHECKING`. mypy is
  clean on `pyspark.ml` types without new `type: ignore`s. If it isn't, stop and report (SPEC §8.5).
- Out of scope: scoring, recommendations, `run_pipeline`, real ALS fits.
- [x] Done
- [x] Approved

### Session 4: Scoring, recommendations and the writer
- Goal: SPEC §5.6 `score`, `top_recommendations`, `with_titles`, `save_recommendations`.
- Files to touch: `src/pyspark_aws_projects/als_recommender/pipeline.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/pipeline_test.py`.
- Tests to write first (red): the `pipeline_test` bullets for these four functions (SPEC §7.3). In particular, a
  count of 0 → `(0, None)` with the evaluator **not** constructed or called. A count of 3 → the evaluator's value
  as a `float`. `with_titles` joins on `MOVIE_ID` with `"left"`. `save_recommendations` has the full write chain
  including `escape='"'`.
- Acceptance criteria: 100% coverage of `pipeline.py` so far. Each function ≤ 40 lines, complexity ≤ 5.
- Out of scope: `run_pipeline`, real Spark.
- [x] Done
- [x] Approved

### Session 5: run_pipeline and the report
- Goal: SPEC §5.6 `run_pipeline` and §5.7 `format_report`.
- Files to touch: `src/pyspark_aws_projects/als_recommender/pipeline.py`,
  `src/pyspark_aws_projects/als_recommender/report.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/pipeline_test.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/report_test.py`, `tests/shared/constants.py` (`ALS_SAMPLE_REPORT`
  exactly as in SPEC §7.4).
- Tests to write first (red):
  - **`run_pipeline`:** patch every wrapper plus `require_ratings` and `to_recommendations` in `pipeline` with
    `mocker.patch.object`. Check the order (`require_ratings` before `tune`; check it with a shared `mocker.Mock()`
    parent or `call_args_list`), every report field, `bestModel` used for `score` and `top_recommendations`,
    `TOP_K`, and the returned frame being the cached one. Zero ratings (real `require_ratings`, `count` → 0) raise
    `ValueError` and `tune` isn't called.
  - **`format_report`:** the exact SPEC §7.4 string, copied verbatim, plus every other `report_test` case in §7.3.
- Acceptance criteria: 100% unit coverage across `als_recommender` (excluding `__main__`, which doesn't exist yet).
  The output matches SPEC §7.4 byte for byte.
- Out of scope: CLI, real Spark.
- [x] Done
- [x] Approved

### Session 6: Integration tests against real Spark MLlib and the file system
- Goal: prove the semantics on real Spark (SPEC §7.3: `als_recommender_pipeline_spark_test`,
  `als_recommender_reference_data_test`, `als_recommender_writer_filesystem_test`).
- Files to touch: `tests/integration/conftest.py` (`als_sample`), `tests/shared/constants.py` (`ALS_SAMPLE_RATINGS`,
  `ALS_SAMPLE_MOVIES`, `REFERENCE_TUNING`, `ALS_REFERENCE_*` from SPEC §9),
  `tests/integration/als_recommender_pipeline_spark_test.py`,
  `tests/integration/als_recommender_reference_data_test.py`,
  `tests/integration/als_recommender_writer_filesystem_test.py`.
- Tests to write first: these exercise already-written code, so they may pass immediately. To prove each file can
  fail, temporarily break one expected value per file, see it fail, then restore it, and say so in the report. Run
  the full `run_pipeline` on the sample **once** per test module (a module-scoped fixture), since each ALS fit costs
  seconds.
- Acceptance criteria: `uv run pytest -m integration --cov` is green. Locally, with `data/ratings.csv` and
  `data/movies.csv` copied (SPEC §10), the reference test **runs and passes**; without them it skips. With
  `HADOOP_HOME` set, the writer test **runs and passes** on Windows. Integration coverage of `rows`, `tuning` and
  `pipeline` ≥ 95%. Report the wall time of each new file.
- Out of scope: CLI. Any change to `src/`: if a test reveals a bug, stop and report.
- [x] Done
- [x] Approved

### Session 7: CLI entry point and docs
- Goal: `python -m pyspark_aws_projects.als_recommender <ratings> <movies> [--output DIR] [--seed N] [--blocks N]
  [--course-grid]` (SPEC §5.8) plus the doc updates (SPEC §10).
- Files to touch: `src/pyspark_aws_projects/als_recommender/__main__.py`,
  `tests/unit/pyspark_aws_projects/als_recommender/main_test.py`,
  `tests/integration/als_recommender_cli_subprocess_test.py`, `src/pyspark_aws_projects/als_recommender/README.md`,
  `data/README.md`, `README.md`.
- Tests to write first (red): every `main_test` case in SPEC §7.3, then the subprocess tests (one Spark run with
  `--blocks 1 --output`, and the missing-path run).
- Acceptance criteria: all gates green. `uv run pytest -m unit --cov` = 100%. `uv run pytest -m integration --cov`
  ≥ 95% over all of `src`. **Manual check (owner's machine):**
  `uv run python -m pyspark_aws_projects.als_recommender data/ratings.csv data/movies.csv` prints exactly the
  SPEC §5.7 example. If only the last digits differ, report it as a platform float difference, not a failure.
  Adding `--output out/recs` saves 3050 rows. Clean up `out/` and don't commit it. Don't run `--course-grid` (30+
  min); its wiring is unit-tested.
- Out of scope: new features, model persistence, a shared CLI helper.
- [x] Done
- [x] Approved

### After the block

Stage 5 audit → Stage 7 review (the diff will be well over 150 lines) → Stage 9 PR per `docs/AI_WORKFLOW.md`. The
PR touches `pyproject.toml`, `uv.lock` and `.github/projects.json`, which are shared files, so CI runs every project
(`common`, `student_rdd`, `employee_df`, `als_recommender`). Confirm that each project's `coverage-check` passes
(unit 100 / integration 95 / combined 100), and that the `als_recommender` CI jobs install `--group ml`.
