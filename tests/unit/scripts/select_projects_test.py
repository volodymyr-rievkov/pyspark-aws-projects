import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
from pytest_mock import MockerFixture

from scripts import select_projects as sp

REPO_ROOT = Path(__file__).resolve().parents[3]

CONFIG: dict[str, Any] = {
    "shared": ["pyproject.toml", ".github/"],
    "projects": {
        "alpha": {"groups": ["spark"]},
        "beta": {"groups": ["spark", "aws"], "depends_on": ["alpha"]},
        "gamma": {"groups": []},
    },
}

SRC = "src/pyspark_aws_projects"
UNIT = "tests/unit/pyspark_aws_projects"


def names(matrix: dict[str, Any]) -> list[str]:
    return [entry["project"] for entry in matrix["include"]]


@pytest.mark.parametrize(
    ("changed", "prefixes", "expected"),
    [
        (["src/alpha/a.py"], ["src/alpha/"], True),
        (["src/alphabet/a.py"], ["src/alpha/"], False),
        (["x.md", "src/alpha/a.py"], ["src/beta/", "src/alpha/"], True),
        (["x.md"], ["src/alpha/"], False),
        ([], ["src/alpha/"], False),
        (["src/alpha/a.py"], [], False),
    ],
)
def test_touches(changed: list[str], prefixes: list[str], expected: bool) -> None:
    assert sp.touches(changed, prefixes) is expected


@pytest.mark.parametrize(
    ("changed", "expected"),
    [
        ([f"{SRC}/alpha/models.py"], ["alpha", "beta"]),  # beta depends on alpha
        ([f"{UNIT}/alpha/x_test.py"], ["alpha"]),
        (["tests/integration/alpha_cli_test.py"], ["alpha"]),
        (["tests/integration/alphabet_cli_test.py"], []),
        ([f"{SRC}/beta/x.py"], ["beta"]),
        ([f"{SRC}/gamma/x.py", f"{SRC}/beta/x.py"], ["beta", "gamma"]),
        (["docs/readme.md"], []),
        ([], []),
    ],
)
def test_select_projects_by_touched_paths(changed: list[str], expected: list[str]) -> None:
    assert names(sp.select_projects(CONFIG, changed)) == expected


def test_select_projects_follows_dependencies_transitively() -> None:
    chain = {
        "shared": [],
        "projects": {
            "c": {"groups": [], "depends_on": ["b"]},
            "b": {"groups": [], "depends_on": ["a"]},
            "a": {"groups": []},
        },
    }

    assert names(sp.select_projects(chain, [f"{SRC}/a/x.py"])) == ["c", "b", "a"]
    assert names(sp.select_projects(chain, [f"{SRC}/b/x.py"])) == ["c", "b"]


@pytest.mark.parametrize("shared_file", ["pyproject.toml", ".github/workflows/python-tests.yaml"])
def test_select_projects_runs_everything_for_shared_files(shared_file: str) -> None:
    assert names(sp.select_projects(CONFIG, [shared_file])) == ["alpha", "beta", "gamma"]


def test_select_projects_derives_matrix_fields_from_the_project_name() -> None:
    matrix = sp.select_projects(CONFIG, ["pyproject.toml"])
    alpha, beta, gamma = matrix["include"]

    assert alpha == {
        "project": "alpha",
        "group_flags": "--group spark",
        "java": True,
        "services": False,
        "source": f"{SRC}/alpha",
        "unit": f"{UNIT}/alpha",
        "integration": "tests/integration/alpha_*_test.py",
    }
    assert beta["group_flags"] == "--group spark --group aws"
    assert gamma["group_flags"] == ""
    assert gamma["java"] is False


@pytest.mark.parametrize(
    ("changed", "expected"),
    [
        ([f"{SRC}/zeta/x.py"], ["zeta"]),
        ([f"{UNIT}/zeta/x_test.py"], ["zeta"]),
        ([f"{SRC}/zeta/x.py", f"{SRC}/eta/x.py", f"{SRC}/zeta/y.py"], ["eta", "zeta"]),
        ([f"{SRC}/alpha/x.py", f"{UNIT}/gamma/x_test.py"], []),
        ([f"{SRC}/__init__.py"], []),
        (["docs/readme.md"], []),
        ([], []),
    ],
)
def test_unlisted_projects_finds_packages_missing_from_the_config(changed: list[str], expected: list[str]) -> None:
    assert sp.unlisted_projects(CONFIG, changed) == expected


def test_changed_files_asks_git_for_the_diff_against_base(mocker: MockerFixture) -> None:
    run = mocker.patch.object(
        subprocess, "run", return_value=subprocess.CompletedProcess([], 0, stdout="a.py\n\nb/c.md\n")
    )

    assert sp.changed_files("origin/master") == ["a.py", "b/c.md"]
    assert run.call_args.args[0] == ["git", "diff", "--name-only", "origin/master...HEAD"]


def test_main_prints_matrix_json_and_flag(mocker: MockerFixture, capsys: pytest.CaptureFixture[str]) -> None:
    mocker.patch.object(sp, "changed_files", return_value=[f"{SRC}/gamma/x.py"])
    mocker.patch.object(sp, "load_config", return_value=CONFIG)

    assert sp.main(["origin/master"]) == 0

    lines = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert json.loads(lines["matrix"])["include"][0]["project"] == "gamma"
    assert lines["any"] == "true"


def test_main_reports_no_projects(mocker: MockerFixture, capsys: pytest.CaptureFixture[str]) -> None:
    mocker.patch.object(sp, "changed_files", return_value=["docs/x.md"])
    mocker.patch.object(sp, "load_config", return_value=CONFIG)

    sp.main(["origin/master"])

    lines = dict(line.split("=", 1) for line in capsys.readouterr().out.splitlines())
    assert json.loads(lines["matrix"]) == {"include": []}
    assert lines["any"] == "false"


def test_load_config_reads_the_repo_config() -> None:
    config = sp.load_config(REPO_ROOT / ".github" / "projects.json")

    assert {"shared", "projects"} <= config.keys()


def test_every_project_with_tests_is_listed_in_the_config() -> None:
    config = sp.load_config(REPO_ROOT / ".github" / "projects.json")
    unit_root = REPO_ROOT / "tests" / "unit" / "pyspark_aws_projects"
    with_tests = {path.relative_to(unit_root).parts[0] for path in unit_root.rglob("*_test.py")}

    assert with_tests <= config["projects"].keys(), "add the project to .github/projects.json or CI skips its tests"


def test_main_fails_when_a_changed_project_is_missing_from_the_config(
    mocker: MockerFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    mocker.patch.object(sp, "changed_files", return_value=[f"{SRC}/zeta/x.py", f"{SRC}/gamma/x.py"])
    mocker.patch.object(sp, "load_config", return_value=CONFIG)

    assert sp.main(["origin/master"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "zeta" in captured.err
    assert ".github/projects.json" in captured.err


def test_config_paths_exist_for_every_project() -> None:
    config = sp.load_config(REPO_ROOT / ".github" / "projects.json")
    matrix = sp.select_projects(config, ["pyproject.toml"])

    for entry in matrix["include"]:
        assert (REPO_ROOT / entry["source"]).is_dir(), entry["project"]
        assert (REPO_ROOT / entry["unit"]).is_dir(), entry["project"]
        if entry["project"] != "cdc":  # temporary, see specs/cdc/SPEC.md section 8.1
            assert list(REPO_ROOT.glob(entry["integration"])), entry["project"]


def test_config_dependencies_refer_to_listed_projects() -> None:
    config = sp.load_config(REPO_ROOT / ".github" / "projects.json")
    listed = config["projects"].keys()

    for name, entry in config["projects"].items():
        assert set(entry.get("depends_on", [])) <= listed, name


@pytest.mark.parametrize(
    ("groups", "expected"),
    [(["spark", "aws"], True), (["spark", "postgres"], True), (["spark"], False)],
)
def test_select_projects_flags_projects_that_need_services(groups: list[str], expected: bool) -> None:
    config = {"shared": [], "projects": {"db": {"groups": groups}}}

    (entry,) = sp.select_projects(config, [f"{SRC}/db/x.py"])["include"]

    assert entry["services"] is expected
    assert entry["group_flags"] == " ".join(f"--group {group}" for group in groups)
