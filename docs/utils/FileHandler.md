# Utils module
## FileHandler

### Overview

The `FileHandler` class handles file operations such as directory creation, file filtering, MD5 calculation, file deletion, and directory cleanup.

### Constructor

```python
FileHandler(log_handler: LogHandler, utilities: Utilities = Utilities())
```

#### Parameters

- `log_handler` : `LogHandler`
  - LogHandler instance.
- `utilities` : `Utilities`, default=`Utilities()`
  - Utilities instance.

### Methods

#### `_ensure_directory_exists`

```python
@staticmethod
_ensure_directory_exists(path: str) -> None
```

Ensures that the specified directory exists, creating it if necessary.

#### Parameters

- `path` : `str`
  - The directory path to ensure.

#### `_ensure_directories_exist`

```python
_ensure_directories_exist(paths: list[str]) -> None
```

Ensures that all specified directories exist.

#### Parameters

- `paths` : `list[str]`
  - A list of paths to the directories to ensure existence.

#### `_search_directory`

```python
_search_directory(directory: str, suffix: str = "") -> list[str]
```

Searches a directory for files recursively.

#### Parameters

- `directory` : `str`
  - Directory to search.
- `suffix` : `str`, default=`""`
  - Suffix to filter files by (e.g., ".csv").

#### Returns

- `list[str]`
  - List of file paths.

#### `_simple_filename_filter`

```python
_simple_filename_filter(
    filenames: list[str],
    prefix: str = "",
    suffix: str = "",
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None,
    skip_time_step_filtering_variables: list[str] | None = None,
    timesteps: list[str] | None = None,
    norm_path: bool = True,
    use_all_for_include: bool = True,
    mock_time_steps: bool = False
) -> list[str]
```

Filters filenames based on specified criteria.

#### Parameters

- `filenames` : `list[str]`
  - List of filenames to filter.
- `prefix` : `str`, default=`""`
  - Prefix to filter filenames by.
- `suffix` : `str`, default=`""`
  - Suffix to filter filenames by.
- `include_pattern` : `list[str] | None`, default=`None`
  - List of patterns to include in filenames.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - List of patterns to exclude from filenames.
- `skip_time_step_filtering_variables` : `list[str] | None`, default=`None`
  - List of variables to skip time step filtering.
- `timesteps` : `list[str] | None`, default=`None`
  - List of timesteps to include.
- `norm_path` : `bool`, default=`True`
  - Whether to normalize paths.
- `use_all_for_include` : `bool`, default=`True`
  - Check if filename matches patterns using either 'all' or 'any' logic.
- `mock_time_steps` : `bool`, default=`False`
  - If `True`, returns `True` regardless of timesteps.

#### Returns

- `list[str]`
  - List of filtered filenames.

#### `_switchable_pattern_check`

```python
@staticmethod
_switchable_pattern_check(
    filename: str,
    patterns: list[str] | None,
    use_all: bool = True
) -> bool
```

Check if filename matches patterns using either 'all' or 'any' logic.

#### Parameters

- `filename` : `str`
  - The filename to check against patterns.
- `patterns` : `list[str] | None`
  - List of pattern strings to search for in filename.
- `use_all` : `bool`, default=`True`
  - If `True`, all patterns must be present in filename. If `False`, at least one pattern must be present.

#### Returns

- `bool`
  - `True` if the filename matches the pattern requirements, `False` otherwise.

#### `_mock_time_steps`

```python
@staticmethod
_mock_time_steps(
    filename: str,
    timesteps: list[str] | None,
    mock_time_steps: bool = False
) -> bool
```

Checks if filename matches any of the provided timesteps or if mocking is enabled.

#### Parameters

- `filename` : `str`
  - The filename to check.
- `timesteps` : `list[str] | None`
  - List of timesteps to check against.
- `mock_time_steps` : `bool`, default=`False`
  - If `True`, returns `True` regardless of timesteps.

#### Returns

- `bool`
  - `True` if matches or mocked, `False` otherwise.

#### `_advanced_filename_filter`

```python
@staticmethod
_advanced_filename_filter(
    filenames: list[str],
    variables: set[str] | list[str] | None = None,
    patterns: dict[str, set[int] | list[int]] | None = None
) -> list[str]
```

Filters files by variable folder name and/or per-variable level sets.
Each file path is expected to be structured as `…/<variable>/<filename>`;
the parent directory name is used as the variable key.

Filtering logic by case:

| `variables` | `patterns` | Effect |
|---|---|---|
| `None` | `None` | All files pass through unchanged. |
| provided | `None` | Keep files whose parent folder is in `variables`. |
| `None` | provided | For folders that appear as keys in `patterns`, keep only files whose level (parsed from the filename) is in the allowed set. Files in folders not listed in `patterns` pass through. |
| provided | provided | Keep files in `variables`; for those also in `patterns`, further restrict by level. |

#### Parameters

- `filenames` : `list[str]`
  - List of file paths to filter. Each path must include at least one
    parent directory whose name is used as the variable key.
- `variables` : `set[str] | list[str] | None`, default=`None`
  - Allowed variable folder names. Case-insensitive. Pass `None` to skip
    variable filtering.
- `patterns` : `dict[str, set[int] | list[int]] | None`, default=`None`
  - Maps variable folder name (lower-case) to the set of integer level
    values to keep. Files in a folder listed here are only kept if their
    parsed level is in the set. Pass `None` to skip level filtering.

#### Returns

- `list[str]`
  - Filtered list of file paths. Each path appears at most once.

#### `_verify_file_size`

```python
@staticmethod
_verify_file_size(file_path: str, expected_size: int | None) -> bool
```

Verifies that a local file's size matches an expected size.

#### Parameters

- `file_path` : `str`
  - The path to the local file.
- `expected_size` : `int | None`
  - The expected size in bytes, or `None` if unknown.

#### Returns

- `bool`
  - `True` if `expected_size` is `None` (nothing to check) or if the local
    file's size matches `expected_size`, `False` otherwise.

#### `_parse_remote_file_sizes`

```python
@staticmethod
_parse_remote_file_sizes(
    content: bytes,
    filenames: list[str] | None = None
) -> dict[str, int]
```

Parses an Apache directory index (`<pre>`-formatted) into a mapping of
filename to size in bytes. Used by `ForecastDownloader`,
`HistoricalDownloader`, and `MOSMIXDownloader` to obtain DWD-reported file
sizes for post-download integrity verification.

#### Parameters

- `content` : `bytes`
  - The raw HTML content of the directory listing.
- `filenames` : `list[str] | None`, default=`None`
  - If provided, restrict the result to these filenames (matched against
    the href in the index). If `None`, returns sizes for all files listed.

#### Returns

- `dict[str, int]`
  - A dict mapping filename to size in bytes. Directories (hrefs ending in
    "/") and entries without a parseable size are skipped.

#### `_calculate_md5`

```python
@staticmethod
_calculate_md5(file_path: str) -> str
```

Calculates the MD5 hash of a file.

#### Parameters

- `file_path` : `str`
  - The path to the file.

#### Returns

- `str`
  - The MD5 hash of the file.

#### `_delete_files_safely`

```python
_delete_files_safely(files: list[str], label: str = "file") -> None
```

Deletes files safely, handling potential errors.

#### Parameters

- `files` : `list[str]`
  - List of file paths to delete.
- `label` : `str`, default=`"file"`
  - Label for the type of file being deleted (for logging).

#### `_cleanup_empty_dirs`

```python
_cleanup_empty_dirs(base_path: str) -> None
```

Cleans up empty directories within the specified base path.

#### Parameters

- `base_path` : `str`
  - The base directory path to clean up.
