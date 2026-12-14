# etl-postgres: plan

Spec: `specs/etl-postgres/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from `tests/shared/factories/`, `mocker.patch.object`
  only (`mocker.patch.dict` for `os.environ`), fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1: no `first()`/`take()`/`show()`, the `sf` alias, column constants, the password never printed or in
  a `repr`, full sort order, SQL in tests via `psycopg.sql`, no `print`.
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or Spark/Postgres behaves differently, stop and
  report (spec-drift rule in `docs/AI_WORKFLOW.md`).
- **Postgres for integration tests:** `docker compose -f docker-compose.test.yaml up -d --wait` (from Session 2 on).
  Tests that use the `postgres` fixture **fail** without it; never add a skip. Leave the container running between
  sessions if you like; `down -v` resets it.
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and
  `uv run pytest -m integration` when the session touches integration tests, fixtures or Spark-facing code. A
  Spark start costs 10–15 s, so run single files while iterating and the full suite once before committing.
- One commit per session. commitlint rules: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, any scope of ≥ 3
  chars: `etl-postgres` (Session 1 uses `common`), subject 10–100 chars with no trailing period, body
  ≥ 30 chars after a blank line, body lines ≤ 120 chars. End the body with the attribution trailer given by the
  harness.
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

Branch: `feat/etl-postgres-pipeline` (base `master`). Sessions run in order; each depends on the previous one. The
spec and this plan are committed first as a `docs(etl-postgres)` commit.

### Session 1: Move word counting and shared unit fixtures to common (refactor)
- Goal: SPEC §5.1. Behavior-preserving move of `VALUE`/`WORD`/`COUNT`/`WORD_SEPARATOR`, `WordCount`,
  `count_words`, `to_word_counts` into `common/words.py`, the factory to `tests/shared/factories/words.py`, and the
  `frame`/`spark_mock` fixtures to `tests/unit/pyspark_aws_projects/conftest.py`.
- Files to touch: `src/pyspark_aws_projects/common/words.py` (new);
  `src/pyspark_aws_projects/streaming/{schema.py,rows.py}` (delete), `streaming/{models.py,stream.py,__main__.py}`
  (imports; `count_words` removed from `stream.py`);
  `tests/unit/pyspark_aws_projects/conftest.py` (new), `tests/unit/pyspark_aws_projects/common/conftest.py` (new,
  `functions` patching `words.sf`), `tests/unit/pyspark_aws_projects/common/words_test.py` (new: moved cases);
  `tests/unit/pyspark_aws_projects/streaming/{rows_test.py (delete),stream_test.py,conftest.py,main_test.py}`,
  `tests/unit/pyspark_aws_projects/{als_recommender,employee_df}/conftest.py` (delete their `frame` only);
  `tests/shared/factories/{streaming.py → words.py}`, `tests/shared/constants.py` (imports);
  `tests/integration/{streaming_schema_spark_test.py → common_words_spark_test.py}` (use `spark`), and the imports in
  `tests/integration/streaming_*_test.py`; `src/pyspark_aws_projects/streaming/README.md` only if it names the
  deleted modules.
- Tests to write first (red): create `words_test.py` with the moved cases importing from `common.words` (and the
  integration file importing from `common.words`); run them and see `ModuleNotFoundError`. Then move the code.
- Acceptance criteria: test **count** for unit and integration is unchanged from `master` (report before/after
  numbers; the moved cases are the same cases). No test body changes except imports, the patched module and the
  fixture name. `rg "streaming.schema|streaming.rows|factories.streaming"` finds nothing in `src/` and `tests/`.
  100% unit coverage holds. `uv run pytest -m integration tests/integration/streaming_* tests/integration/common_*`
  is green.
- Out of scope: any etl_postgres code. Any behavior change.
- Commit: `refactor(common): ...`.
- [x] Done
- [ ] Approved

### Session 2: Postgres service and the CI matrix flag
- Goal: SPEC §8.1 (dependency group only), §8.2, §8.3 (except the `projects.json` entry for etl_postgres, which
  needs etl tests: Session 3).
- Files to touch: `docker-compose.test.yaml` (new, exactly SPEC §8.2), `docker/postgres/initdb/01-schema.sql`
  (new), `pyproject.toml` + `uv.lock` (`uv add --group postgres "psycopg[binary]>=3.3"`, `default-groups` gains
  `postgres`), `scripts/select_projects.py`, `tests/unit/scripts/select_projects_test.py`,
  `.github/workflows/python-tests.yaml`, `.github/projects.json` (`shared` list only).
- Tests to write first (red): in `select_projects_test`, add `"postgres": False` to the exact-dict assertion and a
  new case: a config project with groups `["spark", "postgres"]` → `"postgres": True`. Red: `KeyError`/dict
  mismatch. Say in the commit body that the existing assertion changed because the matrix gained a field.
- Acceptance criteria: 100% unit coverage of `scripts/select_projects.py` stays. `docker compose -f
  docker-compose.test.yaml up -d --wait` turns healthy and `docker compose ... exec -T postgres psql -U etl -d etl
  -c '\dn'` lists `etl` (paste the output). Both new workflow steps carry the SPEC §8.3 `if` conditions, and the
  file parses: `uv run python -c "import yaml; yaml.safe_load(open('.github/workflows/python-tests.yaml'))"`. `uv sync` installs psycopg.
- Commit: `ci(etl-postgres): ...`.
- Out of scope: Python code in `src/`.
- [x] Done
- [ ] Approved

### Session 3: Settings, `.env.example`, project registration
- Goal: SPEC §5.2, the `PostgresSettingsFactory` (§7.2), the `etl_postgres` entry in `.github/projects.json`
  (§8.1), the `postgres` integration fixture (§7.2) and the first etl integration test.
- Files to touch: `src/pyspark_aws_projects/etl_postgres/settings.py`, `.env.example` (new, exactly SPEC §5.2),
  `tests/shared/factories/etl_postgres.py` (`PostgresSettingsFactory` only),
  `tests/unit/pyspark_aws_projects/etl_postgres/settings_test.py` (delete the `.gitkeep` there),
  `.github/projects.json`, `tests/integration/conftest.py` (`COMPOSE_PASSWORD`, `POSTGRES_CONNINFO`, `postgres`),
  `tests/integration/etl_postgres_settings_postgres_test.py`.
- Tests to write first (red): every `settings_test` case in SPEC §7.3 (red: module missing), including the
  `.env.example` sync check (red until the file exists). Then the settings↔Postgres test.
- Acceptance criteria: 100% unit coverage of `settings.py`. `select_projects_test` passes with the new entry. The
  integration test passes with compose up. **Prove the fail-not-skip rule:** stop the container
  (`docker compose -f docker-compose.test.yaml stop`), run the settings↔Postgres test, paste the failure line (the
  start-it message, reported as failed, not skipped), start it again.
- Out of scope: Spark code.
- [x] Done
- [ ] Approved

### Session 4: Summary model, converter and report
- Goal: SPEC §5.3 `models.py`, §5.4 `summary.py`, §5.6 `report.py`, `WordSummaryFactory` (§7.2), and the
  constants `ETL_SAMPLE_TEXT` and `ETL_SAMPLE_SUMMARY` (§7.4).
- Files to touch: `src/pyspark_aws_projects/etl_postgres/{models.py,summary.py,report.py}`,
  `tests/shared/factories/etl_postgres.py`, `tests/shared/constants.py`,
  `tests/unit/pyspark_aws_projects/etl_postgres/{summary_test.py,report_test.py}`.
- Tests to write first (red): every `summary_test` and `report_test` case in SPEC §7.3. Copy the §7.4 expected
  strings verbatim.
- Acceptance criteria: 100% coverage of `summary.py` and `report.py`; byte-for-byte match with §7.4. Uses
  `common.words.to_word_counts` and `common.table.format_table`; no new sort or table code. Complexity ≤ 5.
- Out of scope: Spark wrappers, CLI.
- [ ] Done
- [ ] Approved

### Session 5: Spark wrappers (unit)
- Goal: SPEC §5.5 `pipeline.py`: constants, `read_lines`, `summarize`, `save_counts`.
- Files to touch: `src/pyspark_aws_projects/etl_postgres/pipeline.py`,
  `tests/unit/pyspark_aws_projects/etl_postgres/conftest.py` (`functions` only),
  `tests/unit/pyspark_aws_projects/etl_postgres/pipeline_test.py`.
- Tests to write first (red): every `pipeline_test` bullet in SPEC §7.3 (both save modes parametrized).
- Acceptance criteria: 100% unit coverage of `pipeline.py`. Types imported under `TYPE_CHECKING`. mypy strict clean
  with no new `type: ignore`. `JDBC_PACKAGE` is exactly `org.postgresql:postgresql:42.7.15`.
- Out of scope: real Spark, CLI.
- [ ] Done
- [ ] Approved

### Session 6: Integration tests against real Spark and Postgres
- Goal: SPEC §7.3 `etl_postgres_pipeline_spark_test`, `etl_postgres_load_postgres_test`,
  `etl_postgres_reference_data_test`; the shared `spark` fixture gets `SPARK_CONFIG` (§7.2).
- Files to touch: `tests/integration/conftest.py` (`spark` config, `pg_settings`, `text_file`),
  `tests/shared/constants.py` (`ETL_REFERENCE_SUMMARY`), the three new test files.
- Tests to write first: these exercise written code, so they may pass at once. To prove each file can fail,
  temporarily break one expected value per file, see it fail, restore it, and say so in the report.
- Acceptance criteria: `uv run pytest -m integration --cov` is green for **all** projects (the `spark` fixture
  change touches every one). With `data/etl_postgres/WordData.txt` copied (SPEC §10), the reference test **runs
  and passes**; without it, it skips. Integration coverage of `etl_postgres` (excluding `__main__.py`, not written
  yet) ≥ 95%. After the run, no `etl.test_*` tables remain (`\dt etl.*` in psql; paste it). Report the wall time of
  each new file. If any behavior differs from SPEC §2/§3/§6, stop and report.
- Out of scope: CLI. Any change to `src/`: if a test reveals a bug, stop and report.
- [ ] Done
- [ ] Approved

### Session 7: CLI entry point
- Goal: SPEC §5.7 `__main__.py`.
- Files to touch: `src/pyspark_aws_projects/etl_postgres/__main__.py`,
  `tests/unit/pyspark_aws_projects/etl_postgres/conftest.py` (`cli_mocks`),
  `tests/unit/pyspark_aws_projects/etl_postgres/main_test.py`.
- Tests to write first (red): every `main_test` case in SPEC §7.3, including the save-before-summarize order and
  both `finally` paths.
- Acceptance criteria: 100% unit coverage of `__main__.py`. `main` and `_parse_args` each ≤ 40 lines,
  complexity ≤ 5 (split a private helper if needed, e.g. for the two pre-Spark checks). Reuses
  `common.cli.positive_int`.
- Out of scope: subprocess tests, docs.
- [ ] Done
- [ ] Approved

### Session 8: CLI subprocess tests, docs and the manual check
- Goal: SPEC §7.3 `etl_postgres_cli_subprocess_test` and the SPEC §10 doc updates.
- Files to touch: `tests/integration/etl_postgres_cli_subprocess_test.py`,
  `src/pyspark_aws_projects/etl_postgres/README.md`, `data/README.md`, `README.md`.
- Tests to write first (red): the subprocess tests. They're red only if the CLI is broken, so prove each can fail
  by breaking one expected value, then restore it.
- Acceptance criteria: all gates green. `uv run pytest -m unit --cov` = 100%. `uv run pytest -m integration --cov`
  ≥ 95% over all of `src`. **Manual check (owner's machine), report each result:**
  1. `cp .env.example .env`, then `uv run --env-file .env python -m pyspark_aws_projects.etl_postgres
     data/etl_postgres/WordData.txt` prints exactly the SPEC §9 output.
  2. Run it again: same output; `psql` shows 361 rows in `etl.word_counts` (overwrite kept it at 361).
  3. `--mode append --top 3`: `psql` shows 722 rows, `sum(count)` 4888.
  4. Without `.env` (`uv run python -m ...`): exit 1 with the password message.
  5. `docker compose -f docker-compose.test.yaml down -v`, then run the CLI: report the error (expect a
     `Connection refused` traceback, exit ≠ 0). Start compose again afterwards if more work follows.
  Don't commit `.env`.
- Out of scope: new features, friendlier JDBC errors, RDS.
- [ ] Done
- [ ] Approved

### After the block

Stage 5 audit → Stage 7 review (the diff will be well over 150 lines) → Stage 9 PR per `docs/AI_WORKFLOW.md`. The
PR touches shared files (`pyproject.toml`, `uv.lock`, workflows, `tests/shared/`, `tests/integration/conftest.py`,
`.github/projects.json`, compose), so CI runs every project (`common`, `student_rdd`, `employee_df`,
`als_recommender`, `streaming`, `etl_postgres`). Confirm that only `etl_postgres` starts Postgres, and that each
project's `coverage-check` passes (unit 100 / integration 95 / combined 100). Before the PR, compare
`settings.py` with `.env.example` (the unit test enforces it too).
