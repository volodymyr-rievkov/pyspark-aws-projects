# CLAUDE.md

# Development workflow: always TDD
- **Write the test first, for every code change** (feature, bug fix, refactor with a behavior change). Order:
  1. **Red:** write the failing test(s) and run them. Confirm they fail for the right reason.
  2. **Green:** write the smallest code that makes them pass.
  3. **Refactor:** clean up with the tests green.
- **A bug fix starts with a regression test** that reproduces the bug and fails before the fix.
- **Never lose a test case.** Don't delete or weaken an existing test to make a change pass. If a requirement
  changes, update the test and the spec in the same change, and say so.
- **Cover every branch and edge case** of the change (empty, boundary, error and "other kind" inputs), not only
  the happy path. Coverage thresholds in CI are a floor, not the goal.
- In the final report, state which tests were added or changed, and that they were seen failing first.
- **While iterating, rerun only the affected tests:** the `*_test.py` files for the modules you touched (or
  tokensave's affected-tests tool). The full `-m unit` / `-m integration` runs stay mandatory before a commit
  or PR (see Quality gates).

# Test conventions:
- **Unit tests mirror the project structure.** `tests/unit/` has the same layout as the source tree: the tests
  for `src/<pkg>/<module>.py` live in `tests/unit/<pkg>/<module>_test.py`.
- **Integration tests cover pairs of components.** Each one exercises a single real interaction between two
  components (e.g. A calling B), not the whole system. Name them after the pair under `tests/integration/`.
- **Markers come from the directory.** `tests/conftest.py` marks everything under `tests/unit/` as `unit` and
  `tests/integration/` as `integration`. Don't add `@pytest.mark.unit`/`pytestmark`.
- **Data comes from factories** (`tests/shared/factories/`), always called as `XFactory.build(...)`. Use a
  literal only when the literal is the thing being asserted (a wire format, a dedup key, a bucket name); else
  refer to the built object (`collection.code`).
- **Patch with `mocker.patch.object(...)`,** never `@mock.patch` decorators. Reusable mocks live in
  `tests/unit/mocks.py` and are unit-only; integration tests use the real services. `tests/shared/` holds only
  what both use: factories and constants.
- **Fixtures live in the nearest `conftest.py`;** `*_test.py` files hold only tests.
- **Keep tests fast.** Unit tests do no real I/O: no network, no `sleep`, no real clock. Use the narrowest
  fixture scope that works, but share expensive integration setup at module/session scope. Use
  `pytest.mark.parametrize` instead of copy-pasted tests. Check with `uv run pytest --durations=10` and flag
  any unit test slower than ~100 ms.

# Quality gates (every PR)

Every PR must pass the pre-commit checks and the unit + integration tests, both locally before the PR is
opened and on GitHub (CI) after.

- **Before opening a PR (locally):** run `uv run pre-commit run --all-files`, then `uv run pytest -m unit` and
  `uv run pytest -m integration`. Fix every failure first. Don't open the PR, or use `--no-verify`, while
  anything is red.
- **After opening the PR (GitHub):** check the workflow runs with `gh pr checks` (or `gh run list/view`). If a
  check fails, fix it, push and re-check until all are green. Don't report the PR as ready while CI is red.
- Coverage thresholds are enforced in CI; see `.github/workflows/` for the current values.
- **After every push to a PR,** run `gh pr checks <number> --watch` until it finishes and report the result.
  Never leave it at "checks pending", and never assume CI is green.
- **Keep `.env.example` in sync with the settings.** Every environment variable that a settings class reads
  must appear in `.env.example` with its default and a one-line note. Add, rename or remove it there in the
  same change as the setting, and update the matching spec. Before opening a PR, compare the settings fields
  with `.env.example`.
- **PR description:** build it from `.github/pull_request_template.md`. Keep every heading and checklist as
  is (checkboxes unticked) and write the summary under "Technical implementation details". Don't write the
  body from scratch.

# Plans and specs

- **Plans** live in `plans/<feature-name>/PLAN.md`.
- **Specs** live in `specs/<feature-name>/SPEC.md`.
- `<feature-name>` is a short kebab-case name, the same for a feature's plan and spec.
- Don't put plans or specs elsewhere (no loose `plan.md`/`spec.md`).
- **Discuss before writing a spec or plan.** First list the open architectural and crucial questions, discuss
  them and wait for my approval. Only then write the spec/plan.
- **A spec or plan is detailed and thorough** (exact file paths, signatures, data models, error contracts,
  tests per session): an executor with no chat context must make zero design decisions.
- **Before executing a plan, ask and wait for answers:** (a) orchestrator (one `plan-implementer` per
  session) or direct implementation in this session; (b) which sessions, or how many, per orchestrator or
  direct run (an orchestrator runs at most 3); (c) stop for approval after each session, or once at the end.
  See `docs/AI_WORKFLOW.md`.
- **Commit attribution goes to the implementer.** The `Co-Authored-By` line names the model that wrote the
  change (e.g. the `plan-implementer` subagent), not the orchestrator that delegated it.

# Python Environment & Package Management with uv

Use uv exclusively for all Python actions in this project.

## Strict Rules
- Never use pip, pip-tools, poetry, virtualenv, or conda.
- Always check for a `uv.lock` before performing operations.
- Do not attempt to manually source `.venv/bin/activate`.

## Approved Commands
- Install dependencies: `uv add <package>`
- Remove dependencies: `uv remove <package>`
- Synchronize environment: `uv sync`
- Running scripts/tools: `uv run <script.py>` or `uv run pytest`

# Code style

- **Reuse before adding.** Before adding a constant, fixture, factory, mock, helper or similar, search for an
  existing one. Don't copy-paste it or create a duplicate. Import it from a single source of truth, and move it
  to a shared place (e.g. `tests/shared/`) if a second consumer needs it. Keep a separate copy only when
  sharing would make no sense.
- **Smallest change that works.** Do what the task needs and no more. No new abstraction, config option, or
  error handling for a case that can't happen. Introduce an abstraction only when a second real use exists.
- **Check the repo and libraries before writing new code.** Before writing a helper or utility, look for it in the
  repo, the stdlib and the dependencies already installed. Don't add a new dependency without saying so.
- **One responsibility per function.** Split a function that needs "and" in its name or grows past ~40 lines.
  Style limits that a tool can enforce (complexity, line length, unused imports) belong in the lint config,
  not here.

- Comments/docstrings: brief, ~3 lines max — orientation, not rationale. Never
  hardcode volatile specifics (table/schema names, PRD decision numbers,
  config values) in them; point to the relevant `specs/<feature-name>/SPEC.md` instead.
  Those values change, and hunting down every comment that quoted them is
  wasted churn.
- Names: prefer generic, role-based function/variable names over ones that encode
  the current implementation detail, so a small logic change doesn't force a rename.

# Repo layout and how to work here

- **One root uv project, one subpackage per course project** (`src/pyspark_aws_projects/<project>/`). Why: the
  template's CI, coverage gates and pre-commit assume a single package. Separate projects would need separate configs.
- **Dependency isolation via uv dependency groups** (`spark`, `postgres`, `aws`), added with `uv add --group <g> <pkg>`
  only when a project needs them. Nothing is pre-installed. Check PySpark supports the pinned Python (3.13) first.
- **Work on one project at a time, one branch each** (`feat/<project>-<block>`), following `docs/AI_WORKFLOW.md`
  (specs in `specs/<project>/SPEC.md`, plans in `plans/<project>/PLAN.md`). Tests mirror the source tree.
- **Keep logic out of Spark/AWS calls:** small pure functions (complexity limit 5) with thin Spark/boto3 wrappers, so
  the 100% unit gate is reachable. Real Spark, Postgres and LocalStack belong in integration tests.
- **Datasets are not in git** (`data/`, gitignored; 64 KB hook limit). Reference answers for checks are in the owner's
  course notes (`CONTEXT.md`, outside this repo); copy the needed numbers into test constants.
- **CI runs only touched projects.** `.github/projects.json` lists each project's dependency groups and `depends_on`;
  `scripts/select_projects.py` derives its source/test paths from the name (integration tests are named
  `tests/integration/<project>_*_test.py`) and builds the matrix. Add an entry when a project gets its first tests.
- **CI:** `pytest -m unit` exits 5 until the first tests exist. For services, create `docker-compose.test.yaml` and
  enable the commented steps in `.github/workflows/python-tests.yaml`.
- **Local PySpark on Windows** needs Java 17 and `winutils` + `HADOOP_HOME`.
