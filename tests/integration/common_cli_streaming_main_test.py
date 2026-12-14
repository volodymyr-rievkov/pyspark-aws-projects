import pytest

from pyspark_aws_projects.streaming.__main__ import _parse_args


def test_streaming_parser_accepts_a_positive_timeout() -> None:
    args = _parse_args(["folder", "--watch", "--timeout", "5"])

    assert args.timeout == 5


@pytest.mark.parametrize("value", ["0", "x"])
def test_streaming_parser_rejects_an_invalid_timeout(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        _parse_args(["folder", "--watch", "--timeout", value])

    assert error.value.code == 2
    assert "--timeout" in capsys.readouterr().err
