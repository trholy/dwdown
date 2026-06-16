# Utils module
## OSHandler

### Overview

The `OSHandler` class handles operations related to object storage, such as bucket management, file fetching, filtering, and integrity verification.

### Constructor

```python
OSHandler(
    log_handler: LogHandler,
    client: Minio,
    filehandler: FileHandler
)
```

#### Parameters

- `log_handler` : `LogHandler`
  - LogHandler instance.
- `client` : `Minio`
  - Minio client instance.
- `filehandler` : `FileHandler`
  - FileHandler instance.

### Class Constants

- `PART_SIZE` : `int` = `5 * 1024 * 1024` (5 MiB)
  - Fixed part size used for all multipart uploads, so the local
    S3-compatible ETag computed by `_compute_s3_etag` matches the ETag
    MinIO returns.

### Methods

#### `_ensure_bucket`

```python
_ensure_bucket(bucket_name: str, create_if_not_exists: bool = False) -> None
```

Ensures that the specified bucket exists, creating it if necessary.

#### Parameters

- `bucket_name` : `str`
  - The name of the bucket to ensure.
- `create_if_not_exists` : `bool`, default=`False`
  - Whether to create the bucket if it does not exist.

#### `_fetch_existing_files`

```python
_fetch_existing_files(
    bucket_name: str,
    remote_prefix: str,
    return_basename: bool = False
) -> dict[str, tuple[str, int]]
```

Fetches existing files from the specified bucket and prefix.

#### Parameters

- `bucket_name` : `str`
  - The name of the bucket.
- `remote_prefix` : `str`
  - The prefix to filter objects by.
- `return_basename` : `bool`, default=`False`
  - Whether to return only the basename of the file.

#### Returns

- `dict[str, tuple[str, int]]`
  - A dictionary mapping object names to `(etag, size)` tuples.

#### `_count_existing_files`

```python
_count_existing_files(
    bucket_name: str,
    remote_prefix: str | None = None
) -> int
```

Counts existing objects in the specified bucket under a given prefix.

#### Parameters

- `bucket_name` : `str`
  - The name of the bucket.
-`remote_prefix` : `str | None`, default=`None`
  - The prefix to filter objects by. If `None`, all objects in the bucket are counted.

#### Returns

- `int`
  -  The number of objects found under the specified prefix.

#### Raises

- `S3Error`
  - If there is an error while fetching or listing objects from the bucket.

#### `_compute_s3_etag`

```python
@staticmethod
_compute_s3_etag(file_path: str, part_size: int) -> str
```

Computes the S3-compatible ETag for a local file. Single-part uploads
(file size <= `part_size`) produce a plain MD5 hex string. Multipart
uploads produce `MD5(MD5_raw(part1) || ... || MD5_raw(partN))-N`.

#### Parameters

- `file_path` : `str`
  - Path to the local file.
- `part_size` : `int`
  - Part size in bytes (must match the value used during upload, i.e.
    `PART_SIZE`).

#### Returns

- `str`
  - The S3 ETag string.

#### `_verify_file_integrity`

```python
_verify_file_integrity(
    local_file_path: str | None = None,
    remote_path: str | None = None,
    bucket_name: str | None = None,
    remote_hash: str | None = None,
    local_md5: str | None = None,
    remote_size: int | None = None
) -> bool
```

Verifies the integrity of a local file against a remote MinIO object using
a size pre-check followed by an S3-compatible ETag comparison. Works for
both single-part (ETag = MD5) and multipart uploads (composite ETag).

#### Parameters

- `local_file_path` : `str | None`, default=`None`
  - The path to the local file.
- `remote_path` : `str | None`, default=`None`
  - The path of the remote object (used only to fetch the ETag/size when
    `remote_hash` is `None`).
- `bucket_name` : `str | None`, default=`None`
  - The name of the bucket (used only when `remote_hash` is `None`).
- `remote_hash` : `str | None`, default=`None`
  - The ETag of the remote object. Fetched via `stat_object` when `None`.
- `local_md5` : `str | None`, default=`None`
  - Unused — retained for backward-compatible call sites. The ETag is
    always recomputed from the file via `_compute_s3_etag`.
- `remote_size` : `int | None`, default=`None`
  - Size of the remote object in bytes, used for the size pre-check.
    Fetched via `stat_object` when `remote_hash` is `None`.

#### Returns

- `bool`
  - True if the local file's size and computed ETag match the remote
    object's size and ETag, False otherwise.
