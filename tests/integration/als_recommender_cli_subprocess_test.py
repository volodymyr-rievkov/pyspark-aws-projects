import subprocess
import sys
from pathlib import Path

import pytest

MODULE = "pyspark_aws_projects.als_recommender"
TIMEOUT_SECONDS = 600


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", MODULE, *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=TIMEOUT_SECONDS,
    )


@pytest.mark.usefixtures("local_writes")
def test_cli_prints_report_and_saves_recommendations(als_sample: tuple[Path, Path], tmp_path: Path) -> None:
    ratings, movies = als_sample
    output = tmp_path / "recs"

    result = _run_cli(str(ratings), str(movies), "--blocks", "1", "--output", str(output))

    assert result.returncode == 0, result.stderr
    assert "Ratings: 38 (6 users, 7 movies)\n" in result.stdout
    assert "Recommendations: 30 (top 5 for 6 users)\n" in result.stdout
    assert f"Saved 30 recommendations to {output}\n" in result.stdout
    assert list(output.glob("part-*.csv"))
    assert "[Stage" not in result.stderr
    assert "psutil" not in result.stderr


def test_cli_reports_missing_file(tmp_path: Path) -> None:
    missing = tmp_path / "missing.csv"

    result = _run_cli(str(missing), str(missing))

    assert result.returncode == 1
    assert result.stderr == f"error: input file not found: {missing}\n"
