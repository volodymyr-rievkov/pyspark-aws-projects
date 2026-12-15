from collections.abc import Iterable, Mapping
from pathlib import Path


def startup_config(test_files: Iterable[Path], configs: Mapping[str, Mapping[str, str]]) -> dict[str, str]:
    """Merge the start-up Spark config of each project that has a collected `<project>_*` test file."""
    names = [path.name for path in test_files]
    merged: dict[str, str] = {}
    for project, config in configs.items():
        if any(name.startswith(f"{project}_") for name in names):
            merged.update(config)
    return merged
