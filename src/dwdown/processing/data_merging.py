import os

import polars as pl

from dwdown.utils.date_time_utilis import DateHandler
from dwdown.utils.df_utilis import DataFrameOperator
from dwdown.utils.file_handling import FileHandler
from dwdown.utils.general_utilis import Utilities
from dwdown.utils.log_handling import LogHandler
from dwdown.utils.manifest_utilis import load_manifest


class DataMerger:
    def __init__(
            self,
            files_path: str,
            join_method: str | None =  None,
            additional_patterns: dict[str, list[int] | int] | None = None,
            mapping_dictionary: dict[str, str] | None = None,
            manifest_path: str | None = None,
            required_columns: set[str] | None = None,
            log_files_path: str | None = None,
    ):
        """
        Initializes the DataEditor with necessary parameters.

        :param files_path: Path to the directory containing input files.
        :param join_method: Method to use for merging dataframes (default is 'outer').
        :param additional_patterns: Additional patterns for file filtering (optional).
        :param mapping_dictionary: Explicit variable-name overrides, taking
         precedence over the discovered variable mapping manifest (optional).
        :param manifest_path: Explicit path to the variable mapping manifest
         written by GribFileManager. If None, it is located automatically by
         searching files_path and its ancestor directories for
         "_variable_mapping_manifest.json".
        :param required_columns: Set of required columns in the dataframes (optional).
        :param log_files_path: Path to the directory for log files (optional).
        """
        self.files_path = os.path.normpath(files_path or "converted_files")
        self.log_files_path = os.path.normpath(log_files_path or "log_files")

        # Initialize Utilities and Date/Time handlers
        self._utilities = Utilities()

        # Initialize Logger
        self._loghandler = LogHandler(
            timehandler=None,  # Not needed for basic logging setup if unused, or pass TimeHandler()
            log_file_path=self.log_files_path,
            logger_name=self.__class__.__name__,
            log_to_console=True,
            log_to_file=True
        )
        self._logger = self._loghandler.get_logger()

        self._datehandler = DateHandler(log_handler=self._loghandler)

        # Initialize FileHandler
        self._filehandler = FileHandler(
            log_handler=self._loghandler,
            utilities=self._utilities
        )
        self._filehandler._ensure_directories_exist([self.files_path, self.log_files_path])

        # Initialize DataFrameOperator
        self._dataframe_operator = DataFrameOperator(log_handler=self._loghandler)

        self._required_columns = required_columns or {
            'latitude', 'longitude', 'valid_time'
        }
        self._join_method = join_method or 'outer'

        # Variable-name resolution: an explicit override always wins; failing
        # that, the dynamic manifest written by GribFileManager (ground truth,
        # discovered at GRIB->CSV conversion time) is the only other source.
        # There is no static hardcoded fallback.
        self._explicit_overrides = dict(mapping_dictionary) if mapping_dictionary else {}
        self._manifest_path_override = manifest_path
        self._manifest_source_path = self._locate_manifest()
        self._manifest = self._load_manifest()

        self.additional_patterns = additional_patterns or {}

        self.selected_parquet_files = []

    def _locate_manifest(self) -> str | None:
        """
        Locates the process-wide variable mapping manifest written by
         GribFileManager. Searches files_path itself, then walks up its
         ancestor directories, since files_path may point directly at the
         directory GribFileManager wrote the manifest to, or at a
         run-specific subdirectory beneath it.

        :return: The manifest path if found, else None.
        """
        if self._manifest_path_override is not None:
            return self._manifest_path_override if os.path.exists(self._manifest_path_override) else None

        current = os.path.normpath(self.files_path)
        for _ in range(4):
            candidate = os.path.join(current, "_variable_mapping_manifest.json")
            if os.path.exists(candidate):
                return candidate
            parent = os.path.dirname(current)
            if parent == current:
                break
            current = parent
        return None

    def _load_manifest(self) -> dict:
        """
        Loads the "variables" section of the variable mapping manifest.

        :return: Mapping of DWD variable token -> manifest entry, or an
         empty dict if no manifest was found or it could not be read.
        """
        return load_manifest(self._manifest_source_path, self._logger)["variables"]

    def _resolve_variable_column(self, variable: str) -> str:
        """
        Resolves the real GRIB2/CSV column name for a DWD filename-token
         variable. Precedence: (1) explicit mapping_dictionary override,
         (2) the discovered variable mapping manifest. There is no
         hardcoded static fallback - an unresolvable variable is an error.

        :param variable: The DWD filename-token variable name.
        :return: The resolved column name.
        :raises ValueError: If the variable cannot be resolved.
        """
        if variable in self._explicit_overrides:
            return self._explicit_overrides[variable]

        entry = self._manifest.get(variable)
        if entry:
            resolved = entry.get("resolved_column")
            if resolved:
                return resolved
            if entry.get("conflict"):
                raise ValueError(
                    f"Ambiguous GRIB column for DWD variable '{variable}':"
                    f" multiple distinct columns were recorded"
                    f" ({entry.get('resolved_columns')}) in the manifest at"
                    f" {self._manifest_source_path}. Pass an explicit"
                    f" mapping_dictionary override to disambiguate."
                )

        raise ValueError(
            f"No known GRIB column for DWD variable '{variable}': not present"
            f" in the explicit mapping_dictionary override and not found in"
            + (
                f" the variable mapping manifest at {self._manifest_source_path}."
                if self._manifest_source_path else
                " any variable mapping manifest (none found)."
            )
            + " Run GribFileManager.get_parquet() for this variable first, or"
              " pass an explicit override."
        )

    def _process_dataframe(
            self,
            df: pl.DataFrame,
            variable_mapped: str,
            additional_pattern: str | None = None,
            skip_variable_validation: bool = False
    ) -> pl.DataFrame | None:
        """
        Processes a DataFrame by validating columns, parsing datetime,
         renaming columns, and filtering the DataFrame.

        :param df: DataFrame to process.
        :param variable_mapped: Mapped variable name.
        :param additional_pattern: Additional pattern to append to the
         variable name.
        :param skip_variable_validation: If True, skip column validation.
        :return: Processed DataFrame or None if validation fails and skipping
         is not allowed.
        """
        columns_exist = self._dataframe_operator._validate_columns_exist(
            df, self._required_columns, variable_mapped
        )

        if not columns_exist and not skip_variable_validation:
            self._logger.warning(f"Skipping variable: {variable_mapped}.")
            return None

        df = df.with_columns(
            self._dataframe_operator._parse_datetime(
                df['valid_time'], 'valid_time'
            ).alias('valid_time')
        )

        if not columns_exist and skip_variable_validation:
            variable_df_name = df.columns[-1]
            self._logger.warning(
                f"Variable validation is skipped."
                f" Using variable: {variable_df_name} from DataFrame."
            )
            variable_name = f"{variable_df_name}_{additional_pattern}"\
                if additional_pattern else variable_df_name
        else:
            variable_name = f"{variable_mapped}_{additional_pattern}"\
                if additional_pattern else variable_mapped

        if variable_name != variable_mapped:
            df = df.rename({variable_mapped: variable_name})

        return self._dataframe_operator._filter_dataframe(
            df, self._required_columns, variable_name)

    def _load_variable_frames(
            self,
            variable: str,
            timesteps: list[int] | None,
            prefix: str | None,
            suffix: str | None,
            include_pattern: list[str] | None,
            exclude_pattern: list[str] | None,
            skip_time_step_filtering_variables: list[str] | None,
            skip_variable_validation: bool
    ) -> list[tuple[int | None, pl.DataFrame]] | None:
        """
        Resolves one variable's Parquet files into processed (level,
         dataframe) pairs: locates its files, filters them by filename/
         timestep/additional-pattern, resolves its real GRIB column name,
         then reads and processes each selected file. Shared by
         `_merge_single_timestep` (a fixed `timesteps`) and
         `build_variable_timeseries` (`timesteps=None`, the whole native
         period).

        :param variable: DWD filename-token variable name (already lowercased).
        :param timesteps: Timesteps to filter files to, or None to skip
         timestep filtering.
        :param prefix: Prefix for filtering filenames.
        :param suffix: Suffix for filtering filenames.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude in filenames.
        :param skip_time_step_filtering_variables: Variables to skip time step filtering.
        :param skip_variable_validation: If True, use the last column of the
         DataFrame as the variable column.
        :return: List of (level, processed dataframe) pairs, or None if no
         files were found or processed for this variable.
        """
        variable_files_path = os.path.normpath(os.path.join(self.files_path, variable))
        parquet_files_path = self._filehandler._search_directory(variable_files_path, ".parquet")

        filtered_files = self._filehandler._simple_filename_filter(
            filenames=parquet_files_path,
            prefix=prefix,
            suffix=suffix,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            skip_time_step_filtering_variables=skip_time_step_filtering_variables,
            timesteps=timesteps
        )

        selected_files = self._match_filenames_by_patterns(
            filenames=filtered_files,
            variable=variable
        )

        if not selected_files:
            return None

        selected_files = self._utilities._string_to_list(selected_files)
        self.selected_parquet_files.extend(selected_files)

        variable_mapped = self._resolve_variable_column(variable)

        results = []
        for parquet_file in selected_files:
            _, level = self._utilities._parse_timestep_and_level(parquet_file)

            df = self._dataframe_operator._read_df_from_parquet(parquet_file)
            if df is None:
                continue

            processed = self._process_dataframe(
                df, variable_mapped, level, skip_variable_validation
            )
            if processed is not None:
                results.append((level, processed))

        return results or None

    def _reduce_merge(
            self,
            frames: list[pl.DataFrame],
            join_method: str
    ) -> pl.DataFrame:
        """
        Folds a list of dataframes into one by repeatedly joining on
         `self._required_columns` with the given join method.

        :param frames: Non-empty list of dataframes to fold together.
        :param join_method: Join method passed to `_merge_dataframes`.
        :return: The single folded dataframe.
        """
        merged = frames[0]
        for frame in frames[1:]:
            merged = self._dataframe_operator._merge_dataframes(
                merged, frame, self._required_columns, join_method
            )
        return merged

    def merge(
            self,
            time_step: str | int | list[str | int],
            variables: list[str],
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            skip_variable_validation: bool = False
    ) -> pl.DataFrame | None:
        """
        Merges dataframes for one or several time steps.

        A single `time_step` behaves exactly as before: all `variables` are
        joined side-by-side on (latitude, longitude, valid_time) for that
        one time step. Passing a list of time steps instead merges each one
        independently (same join, per time step) and stacks the resulting
        rows together - time steps are never joined side-by-side with each
        other, since they don't share `valid_time` and would otherwise
        produce an empty/incorrect join.

        :param time_step: A single time step, or a list of time steps to
         merge and stack together (e.g. [0, 1, 2, 3]).
        :param variables: List of variables to merge.
        :param prefix: Prefix for filtering filenames.
        :param suffix: Suffix for filtering filenames.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude from filenames.
        :param skip_time_step_filtering_variables: Variables to skip time step filtering.
        :param skip_variable_validation: If True, use the last column of the
         DataFrame as the variable column.
        :return: Merged dataframe, or None if no valid dataframes are found
         for any of the requested time steps.
        """
        time_steps = time_step if isinstance(time_step, list) else [time_step]

        per_timestep_frames = []
        for step in time_steps:
            frame = self._merge_single_timestep(
                step, variables, prefix, suffix, include_pattern,
                exclude_pattern, skip_time_step_filtering_variables,
                skip_variable_validation
            )
            if frame is not None:
                per_timestep_frames.append(frame)
            else:
                self._logger.warning(f"No data merged for time_step={step}. Skipping.")

        if not per_timestep_frames:
            self._logger.error(
                "No valid dataframes found for any requested time_step. Merging aborted."
            )
            return None

        combined = pl.concat(per_timestep_frames, how="vertical_relaxed")
        return self._dataframe_operator._arrange_df(combined)

    def _merge_single_timestep(
            self,
            time_step: str | int,
            variables: list[str],
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            skip_variable_validation: bool = False
    ) -> pl.DataFrame | None:
        """
        Merges dataframes for exactly one time step. See `merge()` for the
         public, multi-time-step-aware entry point.

        :param time_step: Time step for filtering files.
        :param variables: List of variables to merge.
        :param prefix: Prefix for filtering filenames.
        :param suffix: Suffix for filtering filenames.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude from filenames.
        :param skip_time_step_filtering_variables: Variables to skip time step filtering.
        :param skip_variable_validation: If True, use the last column of the
         DataFrame as the variable column.
        :return: Merged dataframe or None if no valid dataframes are found.
        """
        dataframe_list = []
        df_row_counts = []

        variables = self._utilities._string_to_list(variables)
        variables = [variable.lower() for variable in variables]

        skip_time_step_filtering_variables = self._utilities._string_to_list(
            skip_time_step_filtering_variables
        )
        skip_set = {v.lower() for v in skip_time_step_filtering_variables}

        for variable in variables:
            timesteps = (
                None if variable in skip_set
                else self._datehandler._format_timesteps([int(time_step)])
            )

            results = self._load_variable_frames(
                variable, timesteps, prefix, suffix, include_pattern,
                exclude_pattern, skip_time_step_filtering_variables,
                skip_variable_validation
            )

            if not results:
                self._logger.warning(
                    f"No matching file found for variable: {variable}."
                    f" Skipping."
                )
                continue

            for _, df in results:
                dataframe_list.append(df)
                df_row_counts.append(df.shape[0])

        if not dataframe_list:
            self._logger.error("No valid dataframes found. Merging aborted.")
            return None

        if min(df_row_counts) != max(df_row_counts):
            self._logger.info(
                f"Dataframes have different lengths ranging from "
                f"{min(df_row_counts)} to {max(df_row_counts)}. "
                f"Keep effects of 'join_method' = {self._join_method} in mind!"
            )

        merged_df = self._reduce_merge(dataframe_list, self._join_method)

        return self._dataframe_operator._arrange_df(merged_df)

    def build_variable_timeseries(
            self,
            variable: str,
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            skip_variable_validation: bool = False
    ) -> pl.DataFrame | None:
        """
        Builds one dataframe spanning a single variable's whole available
         period, across ALL of its own native timesteps (unlike `merge()`,
         which selects a single `time_step` shared across every requested
         variable). Files with no timestep token at all (time-invariant
         fields such as HSURF/SOILTYP) are included unconditionally.

        If the variable is present at multiple levels for the same
         timestep (e.g. relhum at 850 hPa and 1000 hPa), each level is kept
         as its own column (e.g. "r_850", "r_1000") rather than being
         concatenated together, which would otherwise collide/duplicate
         (latitude, longitude, valid_time) rows.

        :param variable: DWD filename-token variable name.
        :param prefix: Prefix for filtering filenames.
        :param suffix: Suffix for filtering filenames.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude from filenames.
        :param skip_variable_validation: If True, use the last column of the
         DataFrame as the variable column.
        :return: A dataframe spanning the variable's whole native period, or
         None if no data was found.
        """
        variable = variable.lower()

        results = self._load_variable_frames(
            variable, None, prefix, suffix, include_pattern, exclude_pattern,
            None, skip_variable_validation
        )

        if not results:
            self._logger.warning(f"No files found for variable: {variable}. Skipping.")
            return None

        level_groups: dict[int | None, list[pl.DataFrame]] = {}
        for level, df in results:
            level_groups.setdefault(level, []).append(df)

        level_frames = []
        for level, frames in level_groups.items():
            combined = pl.concat(frames, how="vertical_relaxed")
            before = combined.shape[0]
            combined = combined.unique(maintain_order=False)
            after = combined.shape[0]
            if after != before:
                self._logger.warning(
                    f"Dropped {before - after} duplicate row(s) for"
                    f" variable '{variable}'"
                    + (f", level {level}." if level is not None else ".")
                )
            level_frames.append(combined)

        merged = self._reduce_merge(level_frames, "outer")

        return self._dataframe_operator._arrange_df(merged)

    def _detect_finest_cadence_variable(self, frames: dict[str, pl.DataFrame]) -> str:
        """
        Picks the variable whose real `valid_time` values have the smallest
         minimum spacing (i.e. the most granular native frequency it ever
         reports at), pooling timestamp diffs across all (latitude, longitude)
         groups.

        The minimum (not median) interval is used because DWD NWP models
         commonly switch cadence partway through a run (e.g. ICON-D2 emits
         15-minute steps early on, then hourly for the rest) — a pooled
         median would be dominated by the longer tail and mask the variable's
         finest resolution.

        A variable with fewer than 2 distinct timestamps anywhere (e.g. a
         time-invariant field) is never chosen unless it is the only
         variable available. Ties are broken by input order.

        :param frames: Mapping of variable name to its full-period dataframe.
        :return: The name of the finest-cadence variable.
        """
        best_variable = None
        best_min = None

        for name, df in frames.items():
            diffs = (
                df.sort(['latitude', 'longitude', 'valid_time'])
                .select(
                    pl.col('valid_time').diff().over(['latitude', 'longitude']).alias('diff')
                )
                .drop_nulls()
            )

            if diffs.is_empty():
                continue

            min_diff = min(diffs)
            if best_min is None or min_diff < best_min:
                best_min = min_diff
            median_diff = diffs['diff'].median()
            if median_diff is None:
                continue
            if best_median is None or median_diff < best_median:
                best_median = median_diff
                best_variable = name

        if best_variable is None:
            best_variable = next(iter(frames))

        return best_variable

    def merge_variables(
            self,
            variables: list[str],
            base_variable: str | None = None,
            grid_round_decimals: int | None = None,
            on_grid_mismatch: str = "raise",
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            skip_variable_validation: bool = False
    ) -> pl.DataFrame | None:
        """
        Merges several variables spanning their whole available period into
         one dataframe, correctly handling variables of different native
         time frequency (e.g. one hourly, one every 15 minutes).

        The most granular (finest-cadence) variable's full set of real
         (latitude, longitude, valid_time) rows is used as the base/spine
         of the result, unless `base_variable` is given explicitly. Every
         other variable is joined onto that base with an EXACT match on
         (latitude, longitude, valid_time) - never `merge_asof`/nearest/
         backward-fill - so timestamps that don't exactly coincide are left
         as null rather than invented or filled.

        :param variables: DWD filename-token variables to merge.
        :param base_variable: Optional explicit base/spine variable. If
         None, the finest-cadence variable is auto-detected.
        :param grid_round_decimals: Optional decimal precision for
         tolerating float noise when comparing (latitude, longitude) grids
         across variables. None means exact comparison.
        :param on_grid_mismatch: "raise" (default) to raise ValueError if
         the variables' grids are not identical, or "warn" to log and
         proceed (safe: the join is exact-match, so non-overlapping points
         simply become null).
        :param prefix: Prefix for filtering filenames.
        :param suffix: Suffix for filtering filenames.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude from filenames.
        :param skip_variable_validation: If True, use the last column of the
         DataFrame as the variable column.
        :return: The merged dataframe, or None if no variable had any data.
        :raises ValueError: If grids mismatch and on_grid_mismatch="raise",
         or if an explicit base_variable has no available data.
        """
        variables = [v.lower() for v in self._utilities._string_to_list(variables)]

        frames: dict[str, pl.DataFrame] = {}
        for variable in variables:
            frame = self.build_variable_timeseries(
                variable,
                prefix=prefix,
                suffix=suffix,
                include_pattern=include_pattern,
                exclude_pattern=exclude_pattern,
                skip_variable_validation=skip_variable_validation,
            )
            if frame is not None:
                frames[variable] = frame
            else:
                self._logger.warning(f"Skipping variable '{variable}': no data available.")

        if not frames:
            self._logger.error("No valid dataframes found. Merging aborted.")
            return None

        if len(frames) > 1:
            all_match, _ = self._dataframe_operator._validate_grid_identity(
                frames, grid_round_decimals
            )
            if not all_match:
                message = (
                    f"Grid mismatch detected between variables {list(frames.keys())}:"
                    f" their (latitude, longitude) grids are not identical."
                )
                if on_grid_mismatch == "raise":
                    raise ValueError(message)
                self._logger.warning(
                    message + " Proceeding: non-overlapping points will be null."
                )

        if base_variable is not None:
            base_variable = base_variable.lower()
            if base_variable not in frames:
                raise ValueError(f"base_variable '{base_variable}' has no available data.")
        else:
            base_variable = self._detect_finest_cadence_variable(frames)

        self._logger.info(f"Using '{base_variable}' as the base/spine variable.")

        merged = frames[base_variable]
        for name, frame in frames.items():
            if name == base_variable:
                continue

            base_row_count = merged.shape[0]
            merged = self._dataframe_operator._merge_dataframes(
                merged, frame, self._required_columns, "left"
            )

            value_columns = [c for c in frame.columns if c not in self._required_columns]
            if value_columns:
                matched = merged.select(
                    pl.any_horizontal([pl.col(c).is_not_null() for c in value_columns])
                ).to_series().sum()
                if matched < base_row_count:
                    self._logger.warning(
                        f"{base_row_count - matched} of {base_row_count} row(s) had no"
                        f" exact (latitude, longitude, valid_time) match for variable"
                        f" '{name}' and are null."
                    )

        return self._dataframe_operator._arrange_df(merged)

    def _match_filenames_by_patterns(
            self,
            filenames: list[str],
            variable: str
    ) -> list[str] | None:
        """
        Filters filenames based on additional patterns.

        :param filenames: List of filenames to filter.
        :param variable: Variable for which to filter filenames.
        :return: List of filtered filenames or None if no valid files are found.
        """
        expected_patterns = self.additional_patterns.get(variable, None)

        matching_files = []
        detected_patterns = set()

        for file in filenames:
            filename = os.path.basename(file)
            _, additional_pattern = self._utilities._parse_timestep_and_level(filename)
            detected_patterns.add(additional_pattern)

            if additional_pattern is None or expected_patterns is None:
                matching_files.append(file)
                continue

            if expected_patterns:
                if additional_pattern in expected_patterns:
                    matching_files.append(file)

        if expected_patterns:
            missing_patterns = set(expected_patterns) - detected_patterns
            if missing_patterns:
                self._logger.error(
                    f"Expected additional pattern(s) {missing_patterns}"
                    f" for variable '{variable}', "
                    f"but none were found in available filenames!"
                )

        if detected_patterns and expected_patterns and not matching_files:
            self._logger.warning(
                f"Detected additional pattern(s) {detected_patterns}"
                f" for '{variable}', but no matching selection provided."
                f" Skipping."
            )
            return None

        if not matching_files:
            self._logger.warning(
                f"No valid file found for variable:"
                f" {variable} with required pattern."
            )
            return None

        return matching_files

    def delete(self) -> None:
        """
        Deletes local files after successful processing.

        """
        self._filehandler._delete_files_safely(
            self.selected_parquet_files, "parquet file")
        self._filehandler._cleanup_empty_dirs(self.files_path)
