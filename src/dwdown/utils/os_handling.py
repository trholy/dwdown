from __future__ import annotations

import hashlib
import logging
import os
import os.path
from typing import TYPE_CHECKING

from minio import Minio
from minio.error import S3Error

from dwdown.utils.file_handling import FileHandler

if TYPE_CHECKING:
    from dwdown.utils.log_handling import LogHandler


class OSHandler:
    """
    A class to handle operations related to object storage, such as bucket management,
    file fetching, filtering, and integrity verification.

    Attributes:
        _client (Minio): The MinIO client for interacting with the object storage.
        _logger (logging.Logger): Logger for logging messages.
    """

    PART_SIZE = 5 * 1024 * 1024  # 5 MiB — fixed part size used for all multipart uploads

    def __init__(
            self,
            log_handler: LogHandler,
            client: Minio,
            filehandler: FileHandler
    ):
        """
        Initializes the OSHandler with a MinIO client and a logger.
        :param log_handler: LogHandler instance.
        :param client: Minio client instance.
        :param filehandler: FileHandler instance.
        """
        self._logger = log_handler.get_logger()
        self._client = client
        self._filehandler = filehandler

    def _ensure_bucket(
        self,
        bucket_name: str,
        create_if_not_exists: bool = False
    ) -> None:
        """
        Ensures that the specified bucket exists, creating it if necessary.

        :param bucket_name: The name of the bucket to ensure.
        :param create_if_not_exists: Whether to create the bucket if it does not exist.
        """
        if not self._client.bucket_exists(bucket_name):
            if create_if_not_exists:
                self._client.make_bucket(bucket_name)
                self._logger.info(f"Created bucket {bucket_name}")
            else:
                self._logger.info(
                    f"Bucket {bucket_name} does not exist and will not be created")
        else:
            self._logger.info(f"Bucket {bucket_name} exists")

    def _fetch_existing_files(
            self,
            bucket_name: str,
            remote_prefix: str,
            return_basename: bool = False
    ) -> dict[str, tuple[str, int]]:
        """
        Fetches existing files from the specified bucket and prefix.

        :param bucket_name: The name of the bucket.
        :param remote_prefix: The prefix to filter objects by.
        :param return_basename: Whether to return only the basename of the file.
        :return: A dictionary mapping object names to ``(etag, size)`` tuples.
        :raises S3Error: If there is an error fetching the files.
        """
        remote_prefix = remote_prefix or ""

        existing_files: dict[str, tuple[str, int]] = {}

        try:
            objects = self._client.list_objects(
                bucket_name,
                prefix=remote_prefix,
                recursive=True)

            for obj_stat in objects:
                obj_name = obj_stat.object_name
                if return_basename:
                    obj_name = os.path.basename(obj_name)
                existing_files[obj_name] = (obj_stat.etag, obj_stat.size)

        except S3Error as e:
            self._logger.error(f"Failed to fetch existing files: {e}")
            raise

        return existing_files

    def _count_existing_files(
            self,
            bucket_name: str,
            remote_prefix: str | None = None
    ) -> int:
        """
        Counts existing objects in the specified bucket under a given prefix.

        :param bucket_name: Name of the bucket.
        :param remote_prefix: Prefix to filter objects by.
        :return: Number of objects found.
        :raises S3Error: If there is an error fetching the files.
        """
        prefix = remote_prefix or ""

        try:
            objects = self._client.list_objects(
                bucket_name=bucket_name,
                prefix=prefix,
                recursive=True,
            )
        except S3Error:
            self._logger.exception(
                "Failed to count existing files in bucket '%s' with prefix '%s'",
                bucket_name,
                prefix,
            )
            raise

        return sum(1 for _ in objects)

    @staticmethod
    def _compute_s3_etag(file_path: str, part_size: int) -> str:
        """
        Computes the S3-compatible ETag for a local file.

        Single-part uploads (file <= part_size) produce a plain MD5 hex string.
        Multipart uploads produce ``MD5(MD5_raw(part1) || ... || MD5_raw(partN))-N``.

        :param file_path: Path to the local file.
        :param part_size: Part size in bytes (must match the value used during upload).
        :return: S3 ETag string.
        """
        parts: list[bytes] = []
        with open(file_path, "rb") as fh:
            while chunk := fh.read(part_size):
                parts.append(hashlib.md5(chunk).digest())
        if len(parts) == 1:
            return parts[0].hex()
        return f"{hashlib.md5(b''.join(parts)).hexdigest()}-{len(parts)}"

    def _verify_file_integrity(
            self,
            local_file_path: str | None = None,
            remote_path: str | None = None,
            bucket_name: str | None = None,
            remote_hash: str | None = None,
            local_md5: str | None = None,
            remote_size: int | None = None,
    ) -> bool:
        """
        Verifies the integrity of a local file against a remote MinIO object.

        Uses a size pre-check followed by S3-compatible ETag comparison. Works
        for both single-part (ETag = MD5) and multipart uploads (composite ETag).
        The ``local_md5`` parameter is retained for call-site compatibility but
        is not used; the ETag is always recomputed from the file.

        :param local_file_path: Path to the local file.
        :param remote_path: Path of the remote object (used only to fetch ETag/size
            when ``remote_hash`` is None).
        :param bucket_name: Bucket name (used only when ``remote_hash`` is None).
        :param remote_hash: ETag of the remote object. Fetched via stat_object when None.
        :param local_md5: Unused — retained for backward-compatible call sites.
        :param remote_size: Size of the remote object in bytes. Fetched via stat_object
            when ``remote_hash`` is None or multipart ETag detected without size.
        :return: True if size and ETag match, False otherwise.
        """
        try:
            if remote_hash is None:
                obj_stat = self._client.stat_object(bucket_name, remote_path)
                remote_hash = obj_stat.etag
                remote_size = obj_stat.size

            local_size = os.path.getsize(local_file_path)
            if remote_size is not None and local_size != remote_size:
                return False

            computed = self._compute_s3_etag(local_file_path, self.PART_SIZE)
            return computed == remote_hash

        except Exception as e:
            self._logger.error(
                f"Error verifying file integrity for {remote_path}: {e}"
            )
            return False
