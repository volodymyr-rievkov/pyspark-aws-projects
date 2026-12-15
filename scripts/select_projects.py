"""Pick the projects a change touches, so CI tests only those (see .github/projects.json)."""

import json
import re
import subprocess
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

CONFIG_PATH = Path(__file__).resolve().parents[1] / ".github" / "projects.json"

# A project <name> owns these paths; the config only lists its dependency groups and `depends_on`.
SOURCE_ROOT = "src/pyspark_aws_projects"
UNIT_ROOT = "tests/unit/pyspark_aws_projects"
INTEGRATION_ROOT = "tests/integration"
_PACKAGE_PATH = re.compile(rf"^(?:{re.escape(SOURCE_ROOT)}|{re.escape(UNIT_ROOT)})/([^/]+)/")

# Dependency groups whose integration tests need the docker-compose services.
SERVICE_GROUPS = frozenset({"postgres", "aws"})


def load_config(path: Path = CONFIG_PATH) -> dict[str, Any]:
    result: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return result


def touches(changed: Iterable[str], prefixes: Iterable[str]) -> bool:
    prefixes = list(prefixes)
    return any(path.startswith(prefix) for path in changed for prefix in prefixes)


def project_paths(name: str) -> list[str]:
    return [f"{SOURCE_ROOT}/{name}/", f"{UNIT_ROOT}/{name}/", f"{INTEGRATION_ROOT}/{name}_"]


def _matrix_entry(name: str, entry: Mapping[str, Any]) -> dict[str, Any]:
    groups: list[str] = entry["groups"]
    return {
        "project": name,
        "group_flags": " ".join(f"--group {group}" for group in groups),
        "java": "spark" in groups,
        "services": bool(SERVICE_GROUPS & set(groups)),
        "source": f"{SOURCE_ROOT}/{name}",
        "unit": f"{UNIT_ROOT}/{name}",
        "integration": f"{INTEGRATION_ROOT}/{name}_*_test.py",
    }


def _with_dependents(projects: Mapping[str, Any], selected: set[str]) -> set[str]:
    """Add every project that (transitively) depends on a selected one."""
    dependents = {name for name, entry in projects.items() if selected & set(entry.get("depends_on", []))}
    return selected if dependents <= selected else _with_dependents(projects, selected | dependents)


def select_projects(config: Mapping[str, Any], changed: Sequence[str]) -> dict[str, Any]:
    """Build a CI matrix: every project for a shared-file change, else the touched ones and dependents."""
    projects: Mapping[str, Any] = config["projects"]
    if touches(changed, config["shared"]):
        selected = set(projects)
    else:
        edited = {name for name in projects if touches(changed, project_paths(name))}
        source_edited = {name for name in projects if touches(changed, [f"{SOURCE_ROOT}/{name}/"])}
        selected = edited | _with_dependents(projects, source_edited)
    return {"include": [_matrix_entry(name, entry) for name, entry in projects.items() if name in selected]}


def unlisted_projects(config: Mapping[str, Any], changed: Iterable[str]) -> list[str]:
    """Project packages with changed files that have no entry in the config (CI would skip their tests)."""
    found = {match.group(1) for match in map(_PACKAGE_PATH.match, changed) if match}
    return sorted(found - config["projects"].keys())


def changed_files(base: str) -> list[str]:
    result = subprocess.run(  # noqa: S603
        ["git", "diff", "--name-only", f"{base}...HEAD"],  # noqa: S607
        capture_output=True,
        text=True,
        check=True,
    )
    return [line for line in result.stdout.splitlines() if line]


def main(argv: Sequence[str]) -> int:
    """Print `matrix=<json>` and `any=<bool>` lines for $GITHUB_OUTPUT; fail if a project is not in the config."""
    config, changed = load_config(), changed_files(argv[0])
    if missing := unlisted_projects(config, changed):
        sys.stderr.write(f"Add {', '.join(missing)} to .github/projects.json, or CI skips its tests.\n")
        return 1
    matrix = select_projects(config, changed)
    sys.stdout.write(f"matrix={json.dumps(matrix)}\n")
    sys.stdout.write(f"any={'true' if matrix['include'] else 'false'}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
