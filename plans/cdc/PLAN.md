# cdc: plan

Spec: `specs/cdc/SPEC.md` (source of truth; section numbers below refer to it).

## Rules for every session

- Follow `CLAUDE.md`: TDD (write tests, run them and **see them fail for the right reason**, then the minimal code,
  then refactor), `uv` only, unit tests mirror `src/`, data from `tests/shared/factories/`, `mocker.patch.object`
  only (`mocker.patch.dict` for `os.environ`), fixtures in the nearest `conftest.py`.
- Obey SPEC §4.1: no `first()`/`take()`/`show()`, the `sf` alias, column constants, boto3 clients created only in
  `__main__`/`lambda_function`, no endpoints or credentials in code, no `print`.
- **No CDC test skips and no test reads `data/`** (SPEC §7). Don't use the `local_writes` fixture.
- Stay inside "Files to touch". If the SPEC is wrong, ambiguous, or Spark/moto behaves differently, stop and report
  (spec-drift rule in `docs/AI_WORKFLOW.md`).
- **Services for integration tests:** `docker compose -f docker-compose.test.yaml up -d --wait` (Postgres and, from
  Session 1 on, moto). moto tests **fail** without it; never add a skip.
- Fast gate before committing: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, and the integration
  tests the session touched (see the scoped-gate rule). A Spark start costs 10–15 s: run single files while iterating.
  The full `-m integration` run is mandatory before the PR (Session 9).
- One commit per session. commitlint: type ∈ {`feature`, `test`, `ci`, `docs`, `fix`, `refactor`}, scope `cdc`
  (Session 1 may use `ci`), subject 10–100 chars, no trailing period, body ≥ 30 chars after a blank line, body lines
  ≤ 120 chars. End the body with the attribution trailer of the model that wrote the change.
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

## pipeline

Branch: `feat/cdc-pipeline` (base `master`), one block. Sessions run in order; each depends on the previous one.
The spec and this plan are committed first as a `docs(cdc)` commit.

### Session 1: Tooling: aws group, moto service, CI services flag
- Goal: SPEC §8.1–8.3. `uv add --group aws boto3 "boto3-stubs[s3,glue]"`, `aws` in `default-groups`; the `moto`
  compose service; `select_projects` `services` flag; CI steps use it. The `cdc` entry in `projects.json` is Session 2.
- Files to touch: `pyproject.toml`, `uv.lock`, `docker-compose.test.yaml`,
  `scripts/select_projects.py`, `.github/workflows/python-tests.yaml`, `tests/unit/scripts/select_projects_test.py`,
  `tests/unit/pyspark_aws_projects/cdc/.gitkeep` (keep for now).
- Tests to write first (red): in `select_projects_test.py` change the exact-dict assertion from `"postgres"` to
  `"services"` (requirement change, say so in the commit body) and add the parametrized groups → `services` cases
  of SPEC §7.4; see them fail with `KeyError`/assertion.
- Acceptance criteria: unit tests green; `docker compose -f docker-compose.test.yaml up -d --wait` brings both
  services healthy and `curl -fs http://localhost:5000/moto-api/` works; `uv run python -c "import boto3,
  mypy_boto3_s3"` works.
- Out of scope: any `cdc` source code, `.env.example` (Session 2).
- [x] Done
- [ ] Approved

### Session 2: Models, settings, `.env.example` and the shared env-example reader
- Goal: SPEC §5.1, §5.2, the factories of §7.1, `tests/shared/env_example.py`, `MOTO_ENDPOINT`/`MOTO_ENV`; the
  `cdc` entry in `.github/projects.json` with the temporary integration-glob exemption of SPEC §8.1.
- Files to touch: `src/pyspark_aws_projects/cdc/{models.py,settings.py}`, `.env.example`,
  `tests/shared/env_example.py`, `tests/shared/constants.py` (`MOTO_*` only), `tests/shared/factories/cdc.py`
  (`PersonFactory`, `ChangeFactory`, `CdcSettingsFactory`, `RunSummaryFactory`, `S3EventFactory`; the
  `RunSummaryFactory` default is the `CDC_SAMPLE_RUN` values of §7.3),
  `tests/unit/pyspark_aws_projects/cdc/settings_test.py` (delete `.gitkeep`),
  `tests/unit/pyspark_aws_projects/etl_postgres/settings_test.py`, `.github/projects.json`,
  `tests/unit/scripts/select_projects_test.py` (the §8.1 exemption only).
- Tests to write first (red): `settings_test.py` per §7.4, including the `.env.example` check (needs
  `JOB_NAME_ENV`/`DEFAULT_JOB_NAME`: define them in `lambda_function.py` as constants only in this session); the
  etl test rewritten to `read_env_example()` + `ETL_POSTGRES_*` subset (requirement change). See them fail on
  imports. Then add the `cdc` entry and see `test_config_paths_exist_for_every_project` fail on `cdc` before adding
  the exemption.
- Acceptance criteria: both settings tests green; the etl test keeps every assertion it had, scoped to its prefix;
  `select_projects_test.py` green; `.github/projects.json` validates (`check json`).
- Out of scope: the handler itself.
- [x] Done
- [ ] Approved

### Session 3: DMS simulator (pure)
- Goal: SPEC §3.1, §5.3. `parse_statement`, `apply_statement`, `read_dump`, `load_csv`, `changes_csv`.
- Files to touch: `src/pyspark_aws_projects/cdc/dms.py`, `tests/shared/constants.py` (`CDC_SAMPLE_DUMP`,
  `CDC_SAMPLE_LOAD_CSV`, `CDC_SAMPLE_CHANGES_CSV`, `CDC_SAMPLE_LOAD`, `CDC_SAMPLE_CHANGES`),
  `tests/unit/pyspark_aws_projects/cdc/dms_test.py`.
- Tests to write first (red): every `dms_test` case of §7.4.
- Acceptance criteria: 100 % unit coverage of `dms.py`; complexity ≤ 5 everywhere.
- Out of scope: uploading (Session 8).
- [x] Done
- [ ] Approved

### Session 4: Snapshot keys, op counts and reports (pure)
- Goal: SPEC §3.4, §3.5, §5.4–5.6.
- Files to touch: `src/pyspark_aws_projects/cdc/{snapshots.py,changes.py,report.py}`, `tests/shared/constants.py`
  (`CDC_SAMPLE_RUN`), `tests/unit/pyspark_aws_projects/cdc/{snapshots_test.py,changes_test.py,report_test.py}`.
- Tests to write first (red): the three files' cases of §7.4 (report texts exactly as §3.5).
- Acceptance criteria: 100 % unit coverage of the three modules.
- Out of scope: Spark.
- [x] Done
- [ ] Approved

### Session 5: Spark merge wrappers
- Goal: SPEC §3.3, §5.7, and removing the temporary `cdc` exemption of SPEC §8.1 now that the first
  `tests/integration/cdc_*_test.py` exists.
- Files to touch: `src/pyspark_aws_projects/cdc/merge.py`, `tests/unit/pyspark_aws_projects/cdc/{conftest.py,
  merge_test.py}` (`functions`, `window` fixtures), `tests/shared/constants.py` (`CDC_SAMPLE_RESULT`,
  `CDC_SAMPLE_SNAPSHOT_CSV`, the edge set), `tests/integration/conftest.py` (only if a small CSV-writing fixture is
  needed; reuse `text_folder` first), `tests/integration/{cdc_dms_spark_test.py,cdc_merge_spark_test.py}`,
  `tests/unit/scripts/select_projects_test.py` (remove the §8.1 exemption only).
- Tests to write first (red): `merge_test` (mocks) and both integration files per §7.4.
- Acceptance criteria: unit 100 % for `merge.py`; both integration files green on real Spark; the edge set gives
  exactly the §7.3 result; `select_projects_test.py` green with no `cdc` exemption left.
- Out of scope: S3.
- [x] Done
- [ ] Approved

### Session 6: S3 storage wrappers and the moto fixtures
- Goal: SPEC §5.8, the §7.2 integration fixtures `moto`, `aws_env`, `s3`, `glue`, `buckets`.
- Files to touch: `src/pyspark_aws_projects/cdc/storage.py`, `tests/unit/pyspark_aws_projects/cdc/{conftest.py
  (s3_mock),storage_test.py}`, `tests/integration/conftest.py`, `tests/integration/cdc_storage_s3_test.py`.
- Tests to write first (red): `storage_test` and `cdc_storage_s3_test` per §7.4.
- Acceptance criteria: unit 100 % for `storage.py`; with moto stopped, the integration file fails with the
  `moto is not reachable` message (check once by hand, then restart moto).
- Out of scope: Glue.
- [x] Done
- [ ] Approved

### Session 7: Lambda handler
- Goal: SPEC §3.2, §5.10.
- Files to touch: `src/pyspark_aws_projects/cdc/lambda_function.py`,
  `tests/unit/pyspark_aws_projects/cdc/lambda_function_test.py`, `tests/integration/cdc_lambda_glue_test.py`.
- Tests to write first (red): both files per §7.4.
- Acceptance criteria: the module imports nothing from the repo; unit 100 %; integration green against moto Glue.
- Out of scope: S3 notification wiring.
- [x] Done
- [ ] Approved

### Session 8: Job orchestration and the CLI
- Goal: SPEC §5.9, §5.11, §6, and `list_snapshots` returning `[]` for a missing bucket (§5.8, amended).
- Files to touch: `src/pyspark_aws_projects/cdc/{job.py,__main__.py,storage.py (list_snapshots only)}`,
  `tests/unit/pyspark_aws_projects/cdc/storage_test.py`, `tests/integration/cdc_storage_s3_test.py` (missing-bucket
  cases only),
  `tests/unit/pyspark_aws_projects/cdc/{conftest.py (cli_mocks),job_test.py,main_test.py}`,
  `tests/integration/{cdc_job_s3_test.py,cdc_cli_subprocess_test.py}` (reuse `tests/shared/subprocess_output.py`).
- Tests to write first (red): the four files per §7.4, and the `list_snapshots` missing-bucket cases (unit:
  `NoSuchBucket` → `[]`, other error re-raised; integration: missing bucket → `[]`).
- Acceptance criteria: unit 100 % for `cdc`; the job integration test reproduces `CDC_SAMPLE_RUN`; the subprocess
  test starts Spark at most twice. Manual check (not a test): the three §5.11 commands on `data/cdc/Dump` print the
  §9 numbers (101, `I=3 U=2 D=1`, `101 -> 103`); paste the output into the session report.
- Out of scope: docs.
- [ ] Done
- [ ] Approved

### Session 9: Docs and the full gates
- Goal: SPEC §10; run the full gates.
- Files to touch: `src/pyspark_aws_projects/cdc/README.md`, `data/README.md`, `README.md`.
- Tests to write first (red): none (docs only).
- Acceptance criteria: `uv run pre-commit run --all-files`, `uv run pytest -m unit`, `uv run pytest -m integration`
  all green with compose up; `.env.example` matches `settings.py` + `lambda_function.py`; SPEC matches the code
  (amend it in its own commit if anything drifted).
- Out of scope: opening the PR (Stage 9 of `docs/AI_WORKFLOW.md`).
- [ ] Done
- [ ] Approved
