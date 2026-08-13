import bz2
import glob
import os
import shutil
from datetime import datetime, timezone

import numpy as np
import polars as pl
import xarray as xr

from dwdown.utils.date_time_utilis import DateHandler, TimeHandler
from dwdown.utils.df_utilis import DataFrameOperator
from dwdown.utils.file_handling import FileHandler
from dwdown.utils.general_utilis import Utilities
from dwdown.utils.log_handling import LogHandler
from dwdown.utils.manifest_utilis import load_manifest, save_manifest


class GribFileManager:
    def __init__(
            self,
            files_path: str,
            extracted_files_path: str | None = None,
            converted_files_path: str | None = None,
            log_files_path: str | None = None
    ):
        """
        Initializes the DataProcessor with paths for files, extraction,
         conversion, and logging.

        :param files_path: Path to the directory containing the files to process.
        :param extracted_files_path: Path to the directory for decompressed files.
        :param converted_files_path: Path to the directory for converted files.
        :param log_files_path: Path to the directory for log files.
        """
        self.files_path = os.path.normpath(files_path or "download_files")
        self.extracted_files_path = os.path.normpath(
            extracted_files_path or "extracted_files"
        )
        self.converted_files_path = os.path.normpath(
            converted_files_path or "converted_files"
        )
        self.log_files_path = os.path.normpath(log_files_path or "log_files")
        self.manifest_path = os.path.join(
            self.converted_files_path, "_variable_mapping_manifest.json"
        )

        # Initialize Utilities and Date/Time handlers
        self._utilities = Utilities()
        self._timehandler = TimeHandler()
        # Initialize Logger first
        self._loghandler = LogHandler(
            timehandler=self._timehandler,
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
        self._filehandler._ensure_directories_exist([
            self.files_path, self.extracted_files_path,
            self.converted_files_path, self.log_files_path
        ])

        # Initialize DataFrameOperator
        self._dataframe_operator = DataFrameOperator(log_handler=self._loghandler)

        self.processed_download_files = []
        self.decompressed_files = []
        self.failed_files = []
        self.converted_files = []

    def _get_decompression_path(self, file_path: str) -> str:
        """
        Generates the path for the decompressed file.

        :param file_path: Path to the file to decompress.
        :return: Path to the decompressed file.
        """
        decompressed_file_path = file_path.replace('.bz2', '')
        decompressed_file_path = decompressed_file_path.replace(
            self.files_path, self.extracted_files_path
        )
        decompressed_file_path = os.path.normpath(decompressed_file_path)

        self._filehandler._ensure_directory_exists(os.path.dirname(decompressed_file_path))

        return decompressed_file_path

    def _get_conversion_path(self, file_path: str) -> str:
        """
        Generates the path for the converted file.

        :param file_path: Path to the decompressed file.
        :return: Path to the converted file.
        """
        parquet_file_path = file_path.replace(
            self.extracted_files_path, self.converted_files_path
        )
        parquet_file_path = parquet_file_path.replace('.grib2', '.parquet')
        parquet_file_path = os.path.normpath(parquet_file_path)

        self._filehandler._ensure_directory_exists(os.path.dirname(parquet_file_path))

        return parquet_file_path

    @staticmethod
    def _grib_dataset_to_polars(grib_data: xr.Dataset) -> pl.DataFrame:
        """
        Flattens an xarray Dataset (as opened by cfgrib) into a polars
         DataFrame, broadcasting every coordinate/data variable to the full
         grid shape and ravelling it - equivalent to
         ``grib_data.to_dataframe().reset_index()`` but without building a
         pandas MultiIndex over the full cross product of dims, which is the
         dominant cost of that call on large grids.

        :param grib_data: The xr.Dataset opened via cfgrib for one file.
        :return: A flat polars DataFrame, one row per (dims...) combination.
        """
        dims = list(grib_data.dims)
        shape = tuple(grib_data.sizes[d] for d in dims)

        def _broadcast(var: xr.DataArray) -> np.ndarray:
            reshape_shape = tuple(
                grib_data.sizes[d] if d in var.dims else 1 for d in dims
            )
            return np.broadcast_to(var.values.reshape(reshape_shape), shape)

        columns = {}
        for name, coord in grib_data.coords.items():
            columns[str(name)] = _broadcast(coord).ravel()
        for name, var in grib_data.data_vars.items():
            columns[str(name)] = _broadcast(var).ravel()

        return pl.DataFrame(columns)

    def _decompress_files(self, file_path: str) -> str:
        """
        Decompresses a .bz2 file.

        :param file_path: Path to the file to decompress.
        :return: Path to the decompressed file.
        """
        decompressed_file_path = self._get_decompression_path(file_path)

        try:
            if not os.path.exists(decompressed_file_path):
                with bz2.BZ2File(file_path, 'rb') as bz2_file:
                    with open(decompressed_file_path, 'wb') as output_file:
                        shutil.copyfileobj(bz2_file, output_file)
                self._logger.info(
                    f"Decompressed file: {os.path.basename(decompressed_file_path)}"
                )
            else:
                self._logger.info(
                    f"File already exists: {decompressed_file_path},"
                    f" skipping decompression."
                )
            return decompressed_file_path
        except PermissionError as e:
            self._logger.error(
                f"Permission error while decompressing"
                f" file {file_path}: {e}"
            )
            raise
        except Exception as e:
            self._logger.error(
                f"Error decompressing file {file_path}: {e}"
            )
            raise

    def _record_variable_mapping(self, parquet_file_path: str, grib_data) -> None:
        """
        Records the DWD filename-token -> real GRIB2 column name mapping
         discovered while converting a single file into the process-wide,
         human-readable manifest at
         ``{converted_files_path}/_variable_mapping_manifest.json``.

        This is the single source of truth documenting how a variable's
         download-filename token (e.g. "relhum") relates to the actual
         column cfgrib assigns once the GRIB2 file is opened (e.g. "r") -
         discovered dynamically per conversion rather than guessed from a
         hardcoded table.

        :param parquet_file_path: Path to the Parquet file just written.
        :param grib_data: The xr.Dataset opened via cfgrib for this file.
        """
        try:
            variable_dir = os.path.dirname(parquet_file_path)
            variable = os.path.basename(variable_dir)
            run_dir = os.path.relpath(
                os.path.dirname(variable_dir), self.converted_files_path
            )
            run = None if run_dir in (".", "") else run_dir
            filename = os.path.basename(parquet_file_path)

            resolved_columns = sorted(str(v) for v in grib_data.data_vars)
            if not resolved_columns:
                return

            _, level = self._utilities._parse_timestep_and_level(filename)

            manifest = load_manifest(self.manifest_path, self._logger)
            entry = manifest["variables"].setdefault(variable, {
                "resolved_columns": [],
                "runs_seen": [],
                "levels_seen": [],
                "sample_source_file": filename,
            })

            for column in resolved_columns:
                if column not in entry["resolved_columns"]:
                    entry["resolved_columns"].append(column)
            if run and run not in entry["runs_seen"]:
                entry["runs_seen"].append(run)
            if level is not None and level not in entry["levels_seen"]:
                entry["levels_seen"].append(level)

            entry["conflict"] = len(entry["resolved_columns"]) > 1
            entry["resolved_column"] = (
                entry["resolved_columns"][0] if len(entry["resolved_columns"]) == 1 else None
            )

            manifest["generated_at"] = datetime.now(timezone.utc).isoformat()

            save_manifest(self.manifest_path, manifest)
        except Exception as e:
            self._logger.error(
                f"Error recording variable mapping for {parquet_file_path}: {e}"
            )

    def _grib_to_df(
            self,
            file_path: str,
            apply_geo_filtering: bool,
            start_lat: float | None,
            end_lat: float | None,
            start_lon: float | None,
            end_lon: float | None
    ) -> None:
        """
        Reads a GRIB file into a DataFrame and optionally applies
         geographic filtering.

        :param file_path: Path to the decompressed GRIB file.
        :param apply_geo_filtering: Whether to apply geographic filtering.
        :param start_lat: Starting latitude for filtering.
        :param end_lat: Ending latitude for filtering.
        :param start_lon: Starting longitude for filtering.
        :param end_lon: Ending longitude for filtering.
        """
        parquet_file_path = self._get_conversion_path(file_path)

        try:
            if not os.path.exists(parquet_file_path):
                grib_data = xr.open_dataset(file_path, engine='cfgrib')
                df = self._grib_dataset_to_polars(grib_data)

                self._record_variable_mapping(parquet_file_path, grib_data)

                if apply_geo_filtering:
                    required_columns = {'latitude', 'longitude'}
                    if not required_columns.issubset(df.columns):
                        self._logger.error(
                            f"Missing required columns in GRIB file:"
                            f" {required_columns - set(df.columns)}"
                        )
                        return

                    df = self._dataframe_operator._filter_by_coordinates(
                        df,
                        start_lat, end_lat,
                        start_lon, end_lon
                    )
                self._dataframe_operator._save_as_parquet(df, parquet_file_path)

                self.converted_files.append(parquet_file_path)
            else:
                self._logger.info(
                    f"File already exists: {file_path}, skipping converting."
                )
        except Exception as e:
            self._logger.error(
                f"Error while processing GRIB file {file_path}: {e}"
            )

    def get_filenames(
            self,
            prefix: str | None = None,
            suffix: str | None = None,
            timesteps: list[int] | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            additional_patterns: dict | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            variables: list[str] | None = None
    ) -> list:
        """
        Retrieves filenames based on specified criteria.

        :param prefix: Files must start with this string.
        :param suffix: Files must end with this string.
        :param timesteps: Explicit list of integer timesteps to include (e.g.
         ``[0, 1, 2, ..., 78, 81, 84, ..., 180]``). Pass None to skip
         timestep filtering entirely.
        :param include_pattern: Patterns to include in filenames.
        :param exclude_pattern: Patterns to exclude from filenames.
        :param additional_patterns: Additional patterns for filtering.
        :param skip_time_step_filtering_variables: Variables to skip
         timestep filtering for.
        :param variables: Variables to filter by.
        :return: List of filenames.
        """
        timestep_strings = self._datehandler._format_timesteps(timesteps)

        filenames = self._filehandler._search_directory(self.files_path)
        filenames = self._utilities._flatten_list(filenames)

        filtered_files = self._filehandler._simple_filename_filter(
            filenames=filenames,
            prefix=prefix,
            suffix=suffix,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            skip_time_step_filtering_variables=skip_time_step_filtering_variables,
            timesteps=timestep_strings
        )

        filtered_files = self._filehandler._advanced_filename_filter(
            filenames=filtered_files,
            patterns=additional_patterns,
            variables=variables
        )

        return filtered_files

    def get_parquet(
            self,
            file_names: list[str],
            apply_geo_filtering: bool = False,
            start_lat: float | None = None,
            end_lat: float | None = None,
            start_lon: float | None = None,
            end_lon: float | None = None
    ) -> None:
        """
        Processes files to convert them to Parquet.

        :param file_names: List of file names to process.
        :param apply_geo_filtering: Whether to apply geographic filtering.
        :param start_lat: Starting latitude for filtering.
        :param end_lat: Ending latitude for filtering.
        :param start_lon: Starting longitude for filtering.
        :param end_lon: Ending longitude for filtering.
        """
        if not file_names:
            self._logger.warning("No files provided. Exiting.")
            return

        self._logger.info(f"Processing {len(file_names)} files...")

        for idx, file in enumerate(file_names, start=1):
            try:
                self._logger.info(
                    f"[{idx}/{len(file_names)}] Processing {os.path.basename(file)}."
                )
                decompressed_file_path = self._decompress_files(file)

                self._grib_to_df(
                    decompressed_file_path,
                    apply_geo_filtering,
                    start_lat,
                    end_lat,
                    start_lon,
                    end_lon
                )

                self._logger.info(
                    f"Successfully processed {os.path.basename(file)}."
                )

                self.processed_download_files.append(file)
                self.decompressed_files.extend(
                    [decompressed_file_path] + glob.glob(f"{decompressed_file_path}.*.idx")
                )

            except FileNotFoundError as e:
                self._logger.error(
                    f"File not found: {file}. Skipping. Error: {e}"
                )
                self.failed_files.append(file)

            except Exception as e:
                self._logger.error(f"Error processing {file}: {e}")
                self.failed_files.append(file)

    def delete(
            self,
            delete_downloaded: bool = False,
            delete_decompressed: bool = True,
            converted_files: bool = False
    ) -> None:
        """
        Deletes local files after successful processing.

        :param delete_downloaded: Whether to delete downloaded files.
        :param delete_decompressed: Whether to delete decompressed files.
        :param converted_files: Whether to delete converted files.
        """
        if delete_downloaded:
            self._filehandler._delete_files_safely(
                self.processed_download_files, "downloaded file")
            self._filehandler._cleanup_empty_dirs(self.files_path)

        if delete_decompressed:
            self._filehandler._delete_files_safely(
                self.decompressed_files, "decompressed file")
            self._filehandler._cleanup_empty_dirs(self.extracted_files_path)

        if converted_files:
            self._filehandler._delete_files_safely(
                self.converted_files, "converted file")
            self._filehandler._cleanup_empty_dirs(self.converted_files_path)
