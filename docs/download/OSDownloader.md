# Download module
## OSDownloader

### Overview

The `OSDownloader` class handles downloading files from an Object Storage service (e.g., S3-compatible). It supports secure connections, verifying file integrity using hashes, parallel downloading, and resuming processing by checking for existing files.

### Constructor

```python
OSDownloader(
    endpoint: str,
    access_key: str,
    secret_key: str,
    files_path: str,
    bucket_name: str,
    secure: bool = True,
    log_files_path: str | None = None,
    delay: int | float = 1,
    n_jobs: int = 1,
    retry: int = 0
)
```

#### Parameters

- `endpoint` : `str`
  - The endpoint of the storage service.
- `access_key` : `str`
  - The access key for authentication.
- `secret_key` : `str`
  - The secret key for authentication.
- `files_path` : `str`
  - The local path to the files to be downloaded.
- `bucket_name` : `str`
  - The name of the bucket to download files from.
- `secure` : `bool`, default=`True`
  - Whether to use secure connection (HTTPS).
- `log_files_path` : `str | None`, default=`None`
  - The path to store log files.
- `delay` : `int | float`, default=`1`
  - Optional delay between downloads (in seconds).
- `n_jobs` : `int`, default=`1`
  - Number of parallel jobs for downloading.
- `retry` : `int`, default=`0`
  - Number of retries for failed downloads.

### Methods

#### `_build_download_list`

```python
_build_download_list(filtered_remote_files: dict[str, tuple[str, int]]) -> list[tuple[str, str, str, int]]
```

Builds a list of files to download, skipping those that already exist and match the remote ETag and size.

#### Parameters

- `filtered_remote_files` : `dict[str, tuple[str, int]]`
  - Dictionary mapping remote file paths to `(etag, size)` tuples.

#### Returns

- `list[tuple[str, str, str, int]]`
  - A list of tuples (local_file_path, remote_path, remote_hash, remote_size).

#### `_download_file`

```python
_download_file(
    local_file_path: str,
    remote_path: str,
    check_for_existence: bool,
    remote_hash: str,
    remote_size: int
) -> bool
```

Downloads a single file with immediate logging and integrity check.

#### Parameters

- `local_file_path` : `str`
  - The path to the local file.
- `remote_path` : `str`
  - The path to the remote file.
- `check_for_existence` : `bool`
  - Whether to check for existing files.
- `remote_hash` : `str`
  - The ETag of the remote file for integrity verification.
- `remote_size` : `int`
  - The size of the remote file in bytes, used for the size pre-check
    before computing the ETag.

#### Returns

- `bool`
  - True if the file was downloaded successfully, False otherwise.

#### `_log_summary`

```python
_log_summary() -> None
```

Logs the summary of the download process, including successful and corrupted files.

#### `download`

```python
download(
    check_for_existence: bool = False,
    remote_prefix: str | None = None,
    suffix: str | None = None,
    timesteps: list[int] | None = None,
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None,
    additional_patterns: dict | None = None,
    skip_time_step_filtering_variables: list[str] | None = None,
    variables: list[str] | None = None
) -> None
```

Downloads files from a specified bucket based on given criteria.

> **Note:** Unlike the HTTP downloaders, `OSDownloader` has no separate
> `failed_files` list. All failures — network errors and integrity
> mismatches alike — are collected in `corrupted_files`. Inspect
> `downloaded_files` (remote object paths) and `corrupted_files` after a
> run to audit results. Use `delete()` to remove the corresponding local
> files; it operates on the internal local-path list, not on
> `downloaded_files`.

#### Parameters

- `check_for_existence` : `bool`, default=`False`
  - If True, checks if the file already exists in the download directory and skips the download if it does.
- `remote_prefix` : `str | None`, default=`None`
  - Prefix for the folder in the bucket.
- `suffix` : `str | None`, default=`None`
  - The file extension to filter by.
- `timesteps` : `list[int] | None`, default=`None`
  - Explicit list of integer timesteps to include (e.g.
    `[0, 1, 2, ..., 78, 81, 84, ..., 180]`). Pass `None` to skip timestep
    filtering entirely.
- `include_pattern` : `list[str] | None`, default=`None`
  - List of patterns to include.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - List of patterns to exclude.
- `additional_patterns` : `dict | None`, default=`None`
  - Additional patterns for filtering.
- `skip_time_step_filtering_variables` : `list[str] | None`, default=`None`
  - Variables to skip timestep filtering.
- `variables` : `list[str] | None`, default=`None`
  - List of variables to filter by.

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

#### `delete`

```python
delete() -> None
```

Deletes the local files that were successfully downloaded in the most recent
`download()` call, then removes any directories that became empty. It
operates on local filesystem paths; `downloaded_files` (which holds remote
object paths) is not affected.
