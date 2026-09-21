# Download module
## MOSMIXDownloader

### Overview

The `MOSMIXDownloader` class is responsible for downloading and extracting MOSMIX forecast data (MOSMIX_L, MOSMIX_S, MOSMIX-SNOW_S) from the DWD (Deutscher Wetterdienst) Open Data server.

### Constructor

```python
MOSMIXDownloader(
    mosmix_type: Literal["MOSMIX_L", "MOSMIX_S", "MOSMIX-SNOW_S"],
    base_url: str | None = None,
    files_path: str | None = None,
    extracted_files_path: str | None = None,
    log_files_path: str | None = None,
    delay: int | float = 1,
    retry: int = 0,
    timeout: int = 30
)
```

#### Parameters

- `mosmix_type` : `Literal["MOSMIX_L", "MOSMIX_S", "MOSMIX-SNOW_S"]`
  - Type of MOSMIX forecast to download.
- `base_url` : `str | None`, default=`None`
  - Base URL to fetch data from. If `None`, it is constructed based on `mosmix_type`.
- `files_path` : `str | None`, default=`None`
  - Directory to save downloaded files. Defaults to "download_files".
- `extracted_files_path` : `str | None`, default=`None`
  - Directory to save extracted files. Defaults to "extracted_files".
- `log_files_path` : `str | None`, default=`None`
  - Directory to save log files. Defaults to "log_files".
- `delay` : `int | float`, default=`1`
  - Optional delay between downloads (in seconds).
- `retry` : `int`, default=`0`
  - If > 0, retry failed downloads sequentially this many times.
- `timeout` : `int`, default=`30`
  - Timeout for both the connect and the read timeouts.

### Methods

#### `get_remote_file_sizes`

```python
get_remote_file_sizes(
    url: str,
    filenames: list[str] | None = None
) -> dict[str, int]
```

Fetches remote file sizes (in bytes) from a directory index.

#### Parameters

- `url` : `str`
  - The URL of the directory listing to fetch sizes from.
- `filenames` : `list[str] | None`, default=`None`
  - If provided, restrict the result to these filenames (matched against
    the href in the index). If `None`, returns sizes for all files listed.

#### Returns

- `dict[str, int]`
  - A dict mapping filename to size in bytes. Directories (hrefs ending in
    "/") and entries without a parseable size are skipped.

#### `get_links`

```python
get_links(
    station_ids: list[str] | None = None,
    prefix: str | None = None,
    suffix: str | None = None,
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None
) -> list[str]
```

Generates download links based on the provided filters and MOSMIX type.
Also populates `self.remote_file_sizes` with the DWD-reported size (in
bytes) for each selected file, keyed by basename, used later by
`_download_file` for post-download integrity verification. For `MOSMIX_L`
with `station_ids`, sizes are fetched and merged from each station's
directory listing separately.

#### Parameters

- `station_ids` : `list[str] | None`, default=`None`
  - List of station IDs to filter for. Only relevant for MOSMIX_L if fetching single stations.
    Purely numeric IDs are zero-padded to 5 digits (e.g. `"1001"` -> `"01001"`); alphanumeric IDs
    (e.g. `"M552"`) are passed through unchanged, since not all MOSMIX_L station IDs are numeric.
- `prefix` : `str | None`, default=`None`
  - The prefix that filenames should start with.
- `suffix` : `str | None`, default=`None`
  - The suffix that filenames should end with.
- `include_pattern` : `list[str] | None`, default=`None`
  - Substring patterns that filenames must contain (all must match — AND
    logic). To select a specific forecast run, pass a 10-digit
    `YYYYMMDDhh` token, e.g. `"2026061103"`. This works for both
    single-station (`MOSMIX_L_2026061103_01001.kmz`) and all-stations
    (`MOSMIX_L_2026061103.kmz`) filenames.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - Substring patterns that filenames must not contain (any match rejects
    the file — OR logic).

#### Returns

- `list[str]`
  - A list of download links.

#### `_download_file`

```python
_download_file(link: str, check_for_existence: bool) -> bool
```

Downloads a file from the given link, then verifies the downloaded size
against the DWD-reported size in `self.remote_file_sizes` (no checksum is
available from DWD).

#### Parameters

- `link` : `str`
  - The URL of the file to download.
- `check_for_existence` : `bool`
  - If True, checks if the file already exists in the download directory.
    If its size also matches the expected remote size it is skipped;
    otherwise it is re-downloaded.

#### Returns

- `bool`
  - True if the file was successfully downloaded (or already exists with a
    matching size). False if the download failed, or if the downloaded
    file's size does not match the expected remote size — in which case
    the link is also appended to `self.corrupted_files`.

#### `download`

```python
download(check_for_existence: bool = False) -> None
```

Downloads files from the generated links sequentially. Files that fail
outright or fail the post-download size check (added to
`self.corrupted_files`) are retried via the same `failed_files` retry loop,
up to `self._retry` times. On a successful retry, a link is removed from
both `failed_files` and `corrupted_files`. If any files still have size
mismatches after retries, a warning is logged.

#### Parameters

- `check_for_existence` : `bool`, default=`False`
  - If `True`, checks if the file already exists locally before downloading (provided its size also matches the expected remote size).

#### `extract`

```python
extract(
    zip_files: list[str] | str | None = None,
    check_for_existence: bool = False
) -> None
```

Unpacks downloaded `.kmz` files to `.kml`.

#### Parameters

- `zip_files` : `list[str] | str | None`, default=`None`
  - List of kmz files or a single file to extract. If `None`, tries to use previously generated download links.
- `check_for_existence` : `bool`, default=`False`
  - Skip extracting if target directory exists.

#### `read_data`

```python
read_data(
    zip_files: list[str] | str | None = None,
    save_as_parquet: bool = False
) -> dict[str, pl.DataFrame]
```

Reads unpacked KML data into polars DataFrames.

#### Parameters

- `zip_files` : `list[str] | str | None`, default=`None`
  - Used to identify which folders to look into.
- `save_as_parquet` : `bool`, default=`False`
  - If `True`, save processed DataFrame to Parquet.

#### Returns

- `dict[str, pl.DataFrame]`
  - A dictionary where keys are filenames and values are corresponding DataFrames.
