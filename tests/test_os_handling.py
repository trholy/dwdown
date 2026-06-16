import hashlib
from unittest.mock import MagicMock

import pytest
from minio.error import S3Error

from dwdown.utils.os_handling import OSHandler


@pytest.fixture
def handler():
    log_handler = MagicMock()
    log_handler.get_logger.return_value = MagicMock()
    client = MagicMock()
    filehandler = MagicMock()
    return OSHandler(log_handler=log_handler, client=client, filehandler=filehandler)


def _make_obj(name, etag, size):
    obj = MagicMock()
    obj.object_name = name
    obj.etag = etag
    obj.size = size
    return obj


# _compute_s3_etag

def test_compute_s3_etag_single_part(tmp_path):
    file_path = tmp_path / "file.bin"
    data = b"hello world"
    file_path.write_bytes(data)

    result = OSHandler._compute_s3_etag(str(file_path), part_size=1024)

    assert result == hashlib.md5(data).hexdigest()
    assert "-" not in result


def test_compute_s3_etag_multipart(tmp_path):
    file_path = tmp_path / "file.bin"
    part_size = 5
    part1 = b"AAAAA"
    part2 = b"BBB"
    file_path.write_bytes(part1 + part2)

    result = OSHandler._compute_s3_etag(str(file_path), part_size=part_size)

    expected_composite = hashlib.md5(
        hashlib.md5(part1).digest() + hashlib.md5(part2).digest()
    ).hexdigest()
    assert result == f"{expected_composite}-2"


def test_compute_s3_etag_exact_multiple_of_part_size(tmp_path):
    file_path = tmp_path / "file.bin"
    part_size = 4
    data = b"A" * (part_size * 2)
    file_path.write_bytes(data)

    result = OSHandler._compute_s3_etag(str(file_path), part_size=part_size)

    # Exactly two full parts, no trailing empty part
    assert result.endswith("-2")


def test_compute_s3_etag_empty_file(tmp_path):
    file_path = tmp_path / "empty.bin"
    file_path.write_bytes(b"")

    result = OSHandler._compute_s3_etag(str(file_path), part_size=1024)

    # No chunks are read, so the composite hash is computed over zero parts
    assert result == f"{hashlib.md5(b'').hexdigest()}-0"


# _verify_file_integrity

def test_verify_file_integrity_size_mismatch_short_circuits(handler, tmp_path, monkeypatch):
    file_path = tmp_path / "file.bin"
    file_path.write_bytes(b"1234")

    compute_mock = MagicMock()
    monkeypatch.setattr(OSHandler, "_compute_s3_etag", staticmethod(compute_mock))

    result = handler._verify_file_integrity(
        local_file_path=str(file_path),
        remote_hash="irrelevant",
        remote_size=999,
    )

    assert result is False
    compute_mock.assert_not_called()


def test_verify_file_integrity_size_and_etag_match(handler, tmp_path):
    file_path = tmp_path / "file.bin"
    data = b"hello"
    file_path.write_bytes(data)
    etag = hashlib.md5(data).hexdigest()

    result = handler._verify_file_integrity(
        local_file_path=str(file_path),
        remote_hash=etag,
        remote_size=len(data),
    )

    assert result is True


def test_verify_file_integrity_etag_mismatch(handler, tmp_path):
    file_path = tmp_path / "file.bin"
    data = b"hello"
    file_path.write_bytes(data)

    result = handler._verify_file_integrity(
        local_file_path=str(file_path),
        remote_hash="deadbeef",
        remote_size=len(data),
    )

    assert result is False


def test_verify_file_integrity_fetches_remote_hash_when_none(handler, tmp_path):
    file_path = tmp_path / "file.bin"
    data = b"hello"
    file_path.write_bytes(data)
    etag = hashlib.md5(data).hexdigest()

    obj_stat = MagicMock()
    obj_stat.etag = etag
    obj_stat.size = len(data)
    handler._client.stat_object.return_value = obj_stat

    result = handler._verify_file_integrity(
        local_file_path=str(file_path),
        remote_path="some/remote/path",
        bucket_name="bucket",
    )

    assert result is True
    handler._client.stat_object.assert_called_once_with("bucket", "some/remote/path")


def test_verify_file_integrity_stat_object_raises(handler, tmp_path):
    file_path = tmp_path / "file.bin"
    file_path.write_bytes(b"hello")

    handler._client.stat_object.side_effect = Exception("not found")

    result = handler._verify_file_integrity(
        local_file_path=str(file_path),
        remote_path="some/remote/path",
        bucket_name="bucket",
    )

    assert result is False


def test_verify_file_integrity_local_file_missing(handler, tmp_path):
    missing_path = tmp_path / "missing.bin"

    result = handler._verify_file_integrity(
        local_file_path=str(missing_path),
        remote_hash="anything",
        remote_size=10,
    )

    assert result is False


# _fetch_existing_files

def test_fetch_existing_files_returns_etag_size_tuples(handler):
    handler._client.list_objects.return_value = [
        _make_obj("dir/file1.bin", "etag1", 100),
        _make_obj("dir/file2.bin", "etag2", 200),
    ]

    result = handler._fetch_existing_files("bucket", "dir/")

    assert result == {
        "dir/file1.bin": ("etag1", 100),
        "dir/file2.bin": ("etag2", 200),
    }


def test_fetch_existing_files_return_basename(handler):
    handler._client.list_objects.return_value = [
        _make_obj("dir/file1.bin", "etag1", 100),
    ]

    result = handler._fetch_existing_files("bucket", "dir/", return_basename=True)

    assert result == {"file1.bin": ("etag1", 100)}


def test_fetch_existing_files_s3_error_reraised(handler):
    handler._client.list_objects.side_effect = S3Error(
        response=MagicMock(),
        code="NoSuchBucket",
        message="msg",
        resource="r",
        request_id="rid",
        host_id="hid",
    )

    with pytest.raises(S3Error):
        handler._fetch_existing_files("bucket", "dir/")
