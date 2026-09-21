# Utils module
## DataFrameOperator

### Overview

The `DataFrameOperator` class provides utility methods for operating on polars DataFrames, including validation, filtering, parsing, and merging.

### Constructor

```python
DataFrameOperator(log_handler: LogHandler)
```

#### Parameters

- `log_handler` : `LogHandler`
  - LogHandler instance.

### Methods

#### `_validate_columns_exist`

```python
_validate_columns_exist(
    df: pl.DataFrame,
    required_columns: set[str],
    variable: str
) -> bool
```

Validates that the required columns and the variable column exist in the DataFrame.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to validate.
- `required_columns` : `set[str]`
  - Set of required column names.
- `variable` : `str`
  - Variable column name to check.

#### Returns

- `bool`
  - True if all required columns exist, False otherwise.

#### `_validate_grid_identity`

```python
_validate_grid_identity(
    frames: dict[str, pl.DataFrame],
    round_decimals: int | None = None
) -> tuple[bool, dict[str, frozenset]]
```

Validates that all given DataFrames share the identical (latitude, longitude) grid. Used by `DataMerger.merge_variables()` before joining several independently-built variable timeseries on an exact `(latitude, longitude, valid_time)` match, so a grid mismatch is surfaced as a warning/error instead of silently producing all-null rows.

#### Parameters

- `frames` : `dict[str, pl.DataFrame]`
  - Mapping of variable name to its DataFrame.
- `round_decimals` : `int | None`, default=`None`
  - Optional decimal precision for tolerating float noise in coordinates. None means exact comparison.

#### Returns

- `tuple[bool, dict[str, frozenset]]`
  - Tuple of (True if all grids match, per-variable grid signatures).

#### `_filter_dataframe`

```python
@staticmethod
_filter_dataframe(
    df: pl.DataFrame,
    required_columns: set[str],
    variable: str
) -> pl.DataFrame
```

Filters the DataFrame to include only the required columns and the variable column.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to filter.
- `required_columns` : `set[str]`
  - Set of required column names.
- `variable` : `str`
  - Variable column name to include.

#### Returns

- `pl.DataFrame`
  - Filtered DataFrame.

#### `_parse_datetime`

```python
_parse_datetime(series: pl.Series, column: str) -> pl.Series
```

Parses a Series to datetime format, coercing errors to null.

#### Parameters

- `series` : `pl.Series`
  - Series to parse.
- `column` : `str`
  - Column name for logging purposes.

#### Returns

- `pl.Series`
  - Parsed Series with datetime format.

#### `_filter_by_coordinates`

```python
_filter_by_coordinates(
    df: pl.DataFrame,
    start_lat: float | None,
    end_lat: float | None,
    start_lon: float | None,
    end_lon: float | None
) -> pl.DataFrame
```

Filters a DataFrame by geographic coordinates.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to filter.
- `start_lat` : `float | None`
  - Starting latitude.
- `end_lat` : `float | None`
  - Ending latitude.
- `start_lon` : `float | None`
  - Starting longitude.
- `end_lon` : `float | None`
  - Ending longitude.

#### Returns

- `pl.DataFrame`
  - Filtered DataFrame.

#### `_merge_dataframes`

```python
_merge_dataframes(
    df1: pl.DataFrame,
    df2: pl.DataFrame,
    merge_on: set[str],
    join_method: str
) -> pl.DataFrame
```

Merges two DataFrames on specified columns.

#### Parameters

- `df1` : `pl.DataFrame`
  - First DataFrame.
- `df2` : `pl.DataFrame`
  - Second DataFrame.
- `merge_on` : `set[str]`
  - Set of columns to merge on.
- `join_method` : `str`
  - Method to use for merging (e.g., 'inner', 'outer', 'left', 'right').

#### Returns

- `pl.DataFrame`
  - Merged DataFrame.

#### `_arrange_df`

```python
@staticmethod
_arrange_df(df: pl.DataFrame) -> pl.DataFrame
```

Sorts and arranges the DataFrame columns.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to arrange.

#### Returns

- `pl.DataFrame`
  - Arranged DataFrame.

#### `_read_df_from_parquet`

```python
_read_df_from_parquet(
    parquet_file: str
) -> pl.DataFrame | None
```

Reads a Parquet file into a DataFrame.

#### Parameters

- `parquet_file` : `str`
  - Path to the Parquet file.

#### Returns

- `pl.DataFrame | None`
  - DataFrame if successful, None otherwise.

#### `_save_as_parquet`

```python
_save_as_parquet(
    df: pl.DataFrame,
    file_path: str
) -> None
```

Saves a DataFrame as a Parquet file.

#### Parameters

- `df` : `pl.DataFrame`
  - DataFrame to save.
- `file_path` : `str`
  - Path to save the Parquet file.
