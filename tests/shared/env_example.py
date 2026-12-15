from pathlib import Path

ENV_EXAMPLE = Path(__file__).parents[2] / ".env.example"


def read_env_example() -> dict[str, str]:
    """Return the NAME=value entries of `.env.example` (comments and blank lines skipped)."""
    lines = [line for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]
    return dict(line.split("=", 1) for line in lines)
