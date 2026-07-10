# Utils module
## Utilities

### Overview

The `Utilities` class provides general utility methods, such as converting objects to lists and extracting patterns from filenames.

### Constructor

```python
Utilities()
```

Initializes the Utilities.

### Methods

#### `_string_to_list`

```python
_string_to_list(obj, flatten: bool = False) -> list
```

Converts an object to a list. If the object is a string, it returns a list containing that string.

#### Parameters

- `obj` : `Any`
  - The object to convert to a list.
- `flatten` : `bool`, default=`False`
  - If True, flattens the list if `obj` is a list.

#### Returns

- `list`
  - A list representation of the object.

#### `_flatten_list`

```python
_flatten_list(obj: list | str) -> list
```

Flattens a list of lists or a string into a single list.

#### Parameters

- `obj` : `list | str`
  - List or string to flatten.

#### Returns

- `list`
  - Flattened list.

#### `_parse_timestep_and_level`

```python
@staticmethod
_parse_timestep_and_level(filename: str) -> tuple[int | None, int | None]
```

Parses the DWD timestep/level tokens out of a filename, anchored on locating the 3-digit zero-padded timestep token (the "_NNN_" convention produced by `DateHandler._format_timesteps`). The level, when present, is the digit token immediately following the timestep. A level is only ever read once a timestep has actually been found, so a file with no timestep (e.g. a time-invariant field like HSURF/SOILTYP) never has its run token misread as a level.

#### Parameters

- `filename` : `str`
  - The filename to parse (path or basename accepted).

#### Returns

- `tuple[int | None, int | None]`
  - `(timestep, level)` tuple, each `None` if not present in the filename.
