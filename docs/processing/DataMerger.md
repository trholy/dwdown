# Processing module
## DataMerger

### Overview

The `DataMerger` class is responsible for processing and merging Parquet files. It handles column validation, datetime parsing, filtering, and merging of DataFrames based on specified criteria.

Variable-name resolution (mapping a DWD filename token like `relhum` to its real GRIB2/Parquet column, e.g. `r`) has two sources, in precedence order: (1) an explicit `mapping_dictionary` override, and (2) the variable mapping manifest written by `GribFileManager` during GRIB→Parquet conversion (`_variable_mapping_manifest.json`). There is no static/hardcoded fallback table - a variable that is in neither source raises `ValueError` when it's needed. The manifest is located automatically by searching `files_path` and its ancestor directories, or an explicit path can be passed via `manifest_path`.

### Constructor

```python
DataMerger(
    files_path: str,
    join_method: str | None = None,
    additional_patterns: dict[str, list[int] | int] | None = None,
    mapping_dictionary: dict[str, str] | None = None,
    manifest_path: str | None = None,
    required_columns: set[str] | None = None,
    log_files_path: str | None = None,
)
```

#### Parameters

- `files_path` : `str`
  - Path to the directory containing input files.
- `join_method` : `str | None`, default=`None`
  - Method to use for merging dataframes (default is 'outer', mapped to polars' `"full"` join strategy).
- `additional_patterns` : `dict[str, list[int] | int] | None`, default=`None`
  - Additional patterns for file filtering (optional).
- `mapping_dictionary` : `dict[str, str] | None`, default=`None`
  - Explicit variable-name overrides, taking precedence over the discovered variable mapping manifest (optional).
- `manifest_path` : `str | None`, default=`None`
  - Explicit path to the variable mapping manifest written by `GribFileManager`. If None, it is located automatically by searching `files_path` and its ancestor directories for `_variable_mapping_manifest.json`.
- `required_columns` : `set[str] | None`, default=`None`
  - Set of required columns in the dataframes (optional).
- `log_files_path` : `str | None`, default=`None`
  - Path to the directory for log files (optional).

### Methods

#### `_process_dataframe`

```python
_process_dataframe(
    df: pl.DataFrame,
    variable_mapped: str,
    additional_pattern: str | None = None,
    skip_variable_validation: bool = False
) -> pl.DataFrame | None
```

Processes a DataFrame by validating columns, parsing datetime, renaming columns, and filtering the DataFrame.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to process.
- `variable_mapped` : `str`
  - Mapped variable name.
- `additional_pattern` : `str | None`, default=`None`
  - Additional pattern to append to the variable name.
- `skip_variable_validation` : `bool`, default=`False`
  - If True, skip column validation.

#### Returns

- `pl.DataFrame | None`
  - Processed DataFrame or None if validation fails and skipping is not allowed.

#### `merge`

```python
merge(
    time_step: str | int | list[str | int],
    variables: list[str],
    prefix: str | None = None,
    suffix: str | None = None,
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None,
    skip_time_step_filtering_variables: list[str] | None = None,
    skip_variable_validation: bool = False
) -> pl.DataFrame | None
```

Merges dataframes for one or several time steps. A single `time_step` joins all `variables` side-by-side on `(latitude, longitude, valid_time)` for that one time step, exactly as before. Passing a list of time steps instead merges each one independently (same join, per time step) and stacks the resulting rows together - time steps are never joined side-by-side with each other, since they don't share `valid_time`.

#### Parameters

- `time_step` : `str | int | list[str | int]`
  - A single time step, or a list of time steps to merge and stack together (e.g. `[0, 1, 2, 3]`).
- `variables` : `list[str]`
  - List of variables to merge.
- `prefix` : `str | None`, default=`None`
  - Prefix for filtering filenames.
- `suffix` : `str | None`, default=`None`
  - Suffix for filtering filenames.
- `include_pattern` : `list[str] | None`, default=`None`
  - Patterns to include in filenames.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - Patterns to exclude from filenames.
- `skip_time_step_filtering_variables` : `list[str] | None`, default=`None`
  - Variables to skip time step filtering.
- `skip_variable_validation` : `bool`, default=`False`
  - If True, use the last column of the DataFrame as the variable column.

#### Returns

- `pl.DataFrame | None`
  - Merged dataframe, or None if no valid dataframes are found for any of the requested time steps.

#### `build_variable_timeseries`

```python
build_variable_timeseries(
    variable: str,
    prefix: str | None = None,
    suffix: str | None = None,
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None,
    skip_variable_validation: bool = False
) -> pl.DataFrame | None
```

Builds one dataframe spanning a single variable's whole available period, across ALL of its own native timesteps (unlike `merge()`, which selects a single `time_step` shared across every requested variable). Files with no timestep token at all (time-invariant fields such as HSURF/SOILTYP) are included unconditionally. If the variable is present at multiple levels for the same timestep (e.g. relhum at 850 hPa and 1000 hPa), each level is kept as its own column (e.g. `r_850`, `r_1000`) rather than being concatenated together.

#### Parameters

- `variable` : `str`
  - DWD filename-token variable name.
- `prefix` : `str | None`, default=`None`
  - Prefix for filtering filenames.
- `suffix` : `str | None`, default=`None`
  - Suffix for filtering filenames.
- `include_pattern` : `list[str] | None`, default=`None`
  - Patterns to include in filenames.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - Patterns to exclude from filenames.
- `skip_variable_validation` : `bool`, default=`False`
  - If True, use the last column of the DataFrame as the variable column.

#### Returns

- `pl.DataFrame | None`
  - A dataframe spanning the variable's whole native period, or None if no data was found.

#### `merge_variables`

```python
merge_variables(
    variables: list[str],
    base_variable: str | None = None,
    grid_round_decimals: int | None = None,
    on_grid_mismatch: str = "raise",
    prefix: str | None = None,
    suffix: str | None = None,
    include_pattern: list[str] | None = None,
    exclude_pattern: list[str] | None = None,
    skip_variable_validation: bool = False
) -> pl.DataFrame | None
```

Merges several variables spanning their whole available period into one dataframe, correctly handling variables of different native time frequency (e.g. one hourly, one every 15 minutes). The most granular (finest-cadence) variable's full set of real `(latitude, longitude, valid_time)` rows is used as the base/spine of the result, unless `base_variable` is given explicitly. Every other variable is joined onto that base with an EXACT match on `(latitude, longitude, valid_time)` - never `merge_asof`/nearest/backward-fill - so timestamps that don't exactly coincide are left as null rather than invented or filled.

#### Parameters

- `variables` : `list[str]`
  - DWD filename-token variables to merge.
- `base_variable` : `str | None`, default=`None`
  - Optional explicit base/spine variable. If None, the finest-cadence variable is auto-detected.
- `grid_round_decimals` : `int | None`, default=`None`
  - Optional decimal precision for tolerating float noise when comparing `(latitude, longitude)` grids across variables. None means exact comparison.
- `on_grid_mismatch` : `str`, default=`"raise"`
  - `"raise"` to raise `ValueError` if the variables' grids are not identical, or `"warn"` to log and proceed (safe: the join is exact-match, so non-overlapping points simply become null).
- `prefix` : `str | None`, default=`None`
  - Prefix for filtering filenames.
- `suffix` : `str | None`, default=`None`
  - Suffix for filtering filenames.
- `include_pattern` : `list[str] | None`, default=`None`
  - Patterns to include in filenames.
- `exclude_pattern` : `list[str] | None`, default=`None`
  - Patterns to exclude from filenames.
- `skip_variable_validation` : `bool`, default=`False`
  - If True, use the last column of the DataFrame as the variable column.

#### Returns

- `pl.DataFrame | None`
  - The merged dataframe, or None if no variable had any data.

#### Raises

- `ValueError`
  - If grids mismatch and `on_grid_mismatch="raise"`, or if an explicit `base_variable` has no available data.

#### `_resolve_variable_column`

```python
_resolve_variable_column(variable: str) -> str
```

Resolves the real GRIB2/Parquet column name for a DWD filename-token variable. Precedence: (1) explicit `mapping_dictionary` override, (2) the discovered variable mapping manifest. There is no hardcoded static fallback - an unresolvable variable is an error.

#### Parameters

- `variable` : `str`
  - The DWD filename-token variable name.

#### Returns

- `str`
  - The resolved column name.

#### Raises

- `ValueError`
  - If the variable cannot be resolved, or multiple distinct columns were recorded for it in the manifest (ambiguous).

#### `_load_variable_frames`

```python
_load_variable_frames(
    variable: str,
    timesteps: list[int] | None,
    prefix: str | None,
    suffix: str | None,
    include_pattern: list[str] | None,
    exclude_pattern: list[str] | None,
    skip_time_step_filtering_variables: list[str] | None,
    skip_variable_validation: bool
) -> list[tuple[int | None, pl.DataFrame]] | None
```

Resolves one variable's Parquet files into processed `(level, dataframe)` pairs: locates its files, filters them by filename/timestep/additional-pattern, resolves its real GRIB column name, then reads and processes each selected file. Shared by `merge()` (a fixed `timesteps`) and `build_variable_timeseries()` (`timesteps=None`, the whole native period).

#### Returns

- `list[tuple[int | None, pl.DataFrame]] | None`
  - List of `(level, processed dataframe)` pairs, or None if no files were found or processed for this variable.

#### `_reduce_merge`

```python
_reduce_merge(frames: list[pl.DataFrame], join_method: str) -> pl.DataFrame
```

Folds a list of dataframes into one by repeatedly joining on `required_columns` with the given join method. Used by `merge()` and `build_variable_timeseries()`.

#### `_detect_finest_cadence_variable`

```python
_detect_finest_cadence_variable(frames: dict[str, pl.DataFrame]) -> str
```

Picks the variable whose real `valid_time` values have the smallest minimum spacing (i.e. the most granular native frequency it ever reports at), pooling timestamp diffs across all `(latitude, longitude)` groups. The minimum (not median) interval is used because DWD NWP models commonly switch cadence partway through a run (e.g. ICON-D2 emits 15-minute steps early on, then hourly for the rest) - a pooled median would be dominated by the longer tail. Used by `merge_variables()` to auto-select the base/spine variable when `base_variable` isn't given explicitly.

#### `_match_filenames_by_patterns`

```python
_match_filenames_by_patterns(filenames: list[str], variable: str) -> list[str] | None
```

Filters filenames based on additional patterns.

#### Parameters

- `filenames` : `list[str]`
  - List of filenames to filter.
- `variable` : `str`
  - Variable for which to filter filenames.

#### Returns

- `list[str] | None`
  - List of filtered filenames or None if no valid files are found.

#### `delete`

```python
delete() -> None
```

Deletes local files after successful processing.
