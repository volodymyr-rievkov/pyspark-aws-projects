from pathlib import Path
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from pyspark_aws_projects.cdc.snapshots import SNAPSHOT_PREFIX
from pyspark_aws_projects.cdc.storage import (
    NOT_FOUND,
    download_file,
    download_snapshot,
    ensure_bucket,
    list_snapshots,
    object_exists,
    upload_snapshot,
    upload_text,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

BUCKET = "some-bucket"
KEY = "some/key.csv"


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": "x"}}, "Operation")


def _client(mock: MagicMock) -> "S3Client":
    return cast("S3Client", mock)


def test_ensure_bucket_leaves_an_existing_bucket_alone(s3_mock: MagicMock) -> None:
    ensure_bucket(_client(s3_mock), BUCKET)

    s3_mock.head_bucket.assert_called_once_with(Bucket=BUCKET)
    s3_mock.create_bucket.assert_not_called()


@pytest.mark.parametrize("code", NOT_FOUND)
def test_ensure_bucket_creates_a_missing_bucket(s3_mock: MagicMock, code: str) -> None:
    s3_mock.head_bucket.side_effect = _client_error(code)

    ensure_bucket(_client(s3_mock), BUCKET)

    s3_mock.create_bucket.assert_called_once_with(Bucket=BUCKET)


def test_ensure_bucket_reraises_other_errors(s3_mock: MagicMock) -> None:
    s3_mock.head_bucket.side_effect = _client_error("403")

    with pytest.raises(ClientError):
        ensure_bucket(_client(s3_mock), BUCKET)

    s3_mock.create_bucket.assert_not_called()


def test_object_exists_is_true_when_head_succeeds(s3_mock: MagicMock) -> None:
    assert object_exists(_client(s3_mock), BUCKET, KEY)

    s3_mock.head_object.assert_called_once_with(Bucket=BUCKET, Key=KEY)


@pytest.mark.parametrize("code", NOT_FOUND)
def test_object_exists_is_false_for_a_missing_object(s3_mock: MagicMock, code: str) -> None:
    s3_mock.head_object.side_effect = _client_error(code)

    assert not object_exists(_client(s3_mock), BUCKET, KEY)


def test_object_exists_reraises_other_errors(s3_mock: MagicMock) -> None:
    s3_mock.head_object.side_effect = _client_error("403")

    with pytest.raises(ClientError):
        object_exists(_client(s3_mock), BUCKET, KEY)


def test_upload_text_puts_the_utf8_bytes(s3_mock: MagicMock) -> None:
    upload_text(_client(s3_mock), BUCKET, KEY, "Zoë,Łódź\n")

    s3_mock.put_object.assert_called_once_with(Bucket=BUCKET, Key=KEY, Body="Zoë,Łódź\n".encode())


def test_download_file_creates_the_parent_folder(s3_mock: MagicMock, tmp_path: Path) -> None:
    target = tmp_path / "a" / "b" / "file.csv"

    download_file(_client(s3_mock), BUCKET, KEY, target)

    assert target.parent.is_dir()
    s3_mock.download_file.assert_called_once_with(BUCKET, KEY, str(target))


def test_list_snapshots_collects_the_prefixes_of_every_page(s3_mock: MagicMock) -> None:
    paginator = s3_mock.get_paginator.return_value
    paginator.paginate.return_value = [
        {"CommonPrefixes": [{"Prefix": "snapshots/0001-a/"}, {"Prefix": "snapshots/0002-b/"}]},
        {"CommonPrefixes": [{"Prefix": "snapshots/0003-c/"}]},
    ]

    result = list_snapshots(_client(s3_mock), BUCKET)

    s3_mock.get_paginator.assert_called_once_with("list_objects_v2")
    paginator.paginate.assert_called_once_with(Bucket=BUCKET, Prefix=SNAPSHOT_PREFIX, Delimiter="/")
    assert result == ["snapshots/0001-a/", "snapshots/0002-b/", "snapshots/0003-c/"]


def test_list_snapshots_skips_a_page_without_prefixes(s3_mock: MagicMock) -> None:
    s3_mock.get_paginator.return_value.paginate.return_value = [
        {},
        {"CommonPrefixes": [{"Prefix": "snapshots/0001-a/"}]},
    ]

    assert list_snapshots(_client(s3_mock), BUCKET) == ["snapshots/0001-a/"]


def test_list_snapshots_of_a_missing_bucket_is_empty(s3_mock: MagicMock) -> None:
    s3_mock.get_paginator.return_value.paginate.side_effect = _client_error("NoSuchBucket")

    assert list_snapshots(_client(s3_mock), BUCKET) == []


def test_list_snapshots_reraises_other_errors(s3_mock: MagicMock) -> None:
    s3_mock.get_paginator.return_value.paginate.side_effect = _client_error("AccessDenied")

    with pytest.raises(ClientError):
        list_snapshots(_client(s3_mock), BUCKET)


def test_download_snapshot_names_files_by_their_last_key_part(s3_mock: MagicMock, tmp_path: Path) -> None:
    paginator = s3_mock.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "snapshots/0001-a/part-0.csv"}]},
        {},
        {"Contents": [{"Key": "snapshots/0001-a/part-1.csv"}]},
    ]

    download_snapshot(_client(s3_mock), BUCKET, "snapshots/0001-a/", tmp_path / "current")

    s3_mock.get_paginator.assert_called_once_with("list_objects_v2")
    paginator.paginate.assert_called_once_with(Bucket=BUCKET, Prefix="snapshots/0001-a/")
    assert [call.args for call in s3_mock.download_file.call_args_list] == [
        (BUCKET, "snapshots/0001-a/part-0.csv", str(tmp_path / "current" / "part-0.csv")),
        (BUCKET, "snapshots/0001-a/part-1.csv", str(tmp_path / "current" / "part-1.csv")),
    ]


def test_upload_snapshot_uploads_only_the_part_files_sorted(s3_mock: MagicMock, tmp_path: Path) -> None:
    for name in ("part-1.csv", "_SUCCESS", ".part-1.csv.crc", "part-0.csv"):
        (tmp_path / name).write_text("x", encoding="utf-8")

    upload_snapshot(_client(s3_mock), tmp_path, BUCKET, "snapshots/0002-b/")

    assert [call.args for call in s3_mock.upload_file.call_args_list] == [
        (str(tmp_path / "part-0.csv"), BUCKET, "snapshots/0002-b/part-0.csv"),
        (str(tmp_path / "part-1.csv"), BUCKET, "snapshots/0002-b/part-1.csv"),
    ]
