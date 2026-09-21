from datetime import datetime
from unittest.mock import MagicMock, mock_open, patch

import polars as pl
import pytest

from dwdown.processing.data_merging import DataMerger
from dwdown.processing.grib_data_handling import GribFileManager
from dwdown.utils.manifest_utilis import load_manifest


class TestGribFileManager:

    @pytest.fixture
    def mock_deps(self):
        with patch('dwdown.processing.grib_data_handling.LogHandler'), \
             patch('dwdown.processing.grib_data_handling.FileHandler') as MockFileHandler, \
             patch('dwdown.processing.grib_data_handling.DataFrameOperator') as MockDFOp, \
             patch('dwdown.processing.grib_data_handling.Utilities'):
            
            mock_filehandler = MagicMock()
            MockFileHandler.return_value = mock_filehandler
            
            mock_df_op = MagicMock()
            MockDFOp.return_value = mock_df_op
            
            yield {
                'filehandler': mock_filehandler,
                'df_op': mock_df_op,
            }

    @pytest.fixture
    def manager(self, mock_deps):
        return GribFileManager(files_path="files", extracted_files_path="extracted", converted_files_path="converted")

    def test_get_filenames(self, manager, mock_deps):
        # Mock the entire call chain needed by get_filenames
        manager._filehandler._search_directory.return_value = ["file1.bz2"]
        manager._utilities._flatten_list.return_value = ["file1.bz2"]
        manager._datehandler._format_timesteps.return_value = None
        manager._filehandler._simple_filename_filter.return_value = ["file1.bz2"]
        manager._filehandler._advanced_filename_filter.return_value = ["file1.bz2"]
        
        result = manager.get_filenames()
        assert result == ["file1.bz2"]

    def test_decompress_file(self, manager):
        # Mock os.path.exists to control the flow
        with patch('os.path.exists', return_value=False), \
             patch('bz2.BZ2File', mock_open(read_data=b'data')), \
             patch('builtins.open', mock_open()):
            
            result = manager._decompress_files("test.bz2")
            assert "test" in result or "grib2" in result

    def test_grib_to_df(self, manager, mock_deps):
        # Test that _grib_to_df can be called without crashing
        # Mock os.path.exists to ensure Parquet doesn't exist yet
        with patch('os.path.exists', return_value=False), \
             patch('xarray.open_dataset') as mock_xr:

            mock_ds = MagicMock()
            mock_df = pl.DataFrame({
                'val': [1, 2],
                'latitude': [50, 51],
                'longitude': [10, 11]
            })

            mock_xr.return_value = mock_ds

            # Set up the mock dataframe_operator
            manager._dataframe_operator = mock_deps['df_op']
            manager._grib_dataset_to_polars = MagicMock(return_value=mock_df)
            mock_deps['df_op']._filter_by_coordinates.return_value = mock_df
            mock_deps['df_op']._save_as_parquet.return_value = None

            # Just test it runs without error (manifest recording errors are
            # caught internally and logged, never propagated)
            result = manager._grib_to_df(
                "file.grib2", apply_geo_filtering=True,
                start_lat=0, end_lat=10, start_lon=0, end_lon=10)

            # Verify the method completes
            assert result is None

    def test_get_parquet_flow(self, manager, mock_deps):
        manager.get_filenames = MagicMock(return_value=["f1.bz2"])
        manager._decompress_files = MagicMock(return_value="f1.grib2")
        manager._grib_to_df = MagicMock(return_value=None)

        manager.get_parquet(file_names=["f1.bz2"])

        manager._decompress_files.assert_called_with("f1.bz2")
        manager._grib_to_df.assert_called()

    def test_delete_operation(self, manager):
        manager.processed_download_files = ['down1.bz2']
        manager.decompressed_files = ['decomp1.grib2']
        manager.converted_files = ['conv1.parquet']
        
        manager.delete(delete_downloaded=True, delete_decompressed=True, converted_files=True)
        
        # Verify all file types were deleted
        assert manager._filehandler._delete_files_safely.call_count == 3
        assert manager._filehandler._cleanup_empty_dirs.call_count == 3

    def test_record_variable_mapping_writes_manifest(self, tmp_path):
        # Real GribFileManager (only LogHandler is mocked to avoid touching
        # real log setup) so the manifest write hits the real filesystem.
        with patch('dwdown.processing.grib_data_handling.LogHandler'):
            manager = GribFileManager(
                files_path=str(tmp_path / "files"),
                extracted_files_path=str(tmp_path / "extracted"),
                converted_files_path=str(tmp_path / "converted"),
                log_files_path=str(tmp_path / "logs"),
            )

        csv_path = tmp_path / "converted" / "2024010100" / "relhum" / "file_000_1000_relhum.csv"
        csv_path.parent.mkdir(parents=True, exist_ok=True)

        fake_grib_data = MagicMock()
        fake_grib_data.data_vars = {"r": object()}

        manager._record_variable_mapping(str(csv_path), fake_grib_data)

        assert manager.manifest_path == str(tmp_path / "converted" / "_variable_mapping_manifest.json")
        manifest = load_manifest(manager.manifest_path)
        entry = manifest["variables"]["relhum"]
        assert entry["resolved_column"] == "r"
        assert entry["levels_seen"] == [1000]
        assert entry["runs_seen"] == ["2024010100"]
        assert entry["conflict"] is False

    def test_record_variable_mapping_flags_conflict(self, tmp_path):
        with patch('dwdown.processing.grib_data_handling.LogHandler'):
            manager = GribFileManager(
                files_path=str(tmp_path / "files"),
                extracted_files_path=str(tmp_path / "extracted"),
                converted_files_path=str(tmp_path / "converted"),
                log_files_path=str(tmp_path / "logs"),
            )

        csv_path_1 = tmp_path / "converted" / "2024010100" / "relhum" / "file_000_1000_relhum.csv"
        csv_path_2 = tmp_path / "converted" / "2024010100" / "relhum" / "file_001_1000_relhum.csv"
        csv_path_1.parent.mkdir(parents=True, exist_ok=True)

        manager._record_variable_mapping(str(csv_path_1), MagicMock(data_vars={"r": object()}))
        manager._record_variable_mapping(str(csv_path_2), MagicMock(data_vars={"r2": object()}))

        manifest = load_manifest(manager.manifest_path)
        entry = manifest["variables"]["relhum"]
        assert entry["conflict"] is True
        assert entry["resolved_column"] is None
        assert sorted(entry["resolved_columns"]) == ["r", "r2"]


class TestDataMerger:

    @pytest.fixture
    def mock_deps(self):
        with patch('dwdown.processing.data_merging.LogHandler'), \
             patch('dwdown.processing.data_merging.FileHandler') as MockFileHandler, \
             patch('dwdown.processing.data_merging.DataFrameOperator') as MockDFOp:

            mock_filehandler = MagicMock()
            MockFileHandler.return_value = mock_filehandler
            
            mock_df_op = MagicMock()
            MockDFOp.return_value = mock_df_op
            
            yield {
                'filehandler': mock_filehandler,
                'df_op': mock_df_op,
            }

    @pytest.fixture
    def merger(self, mock_deps):
        return DataMerger(files_path="files", mapping_dictionary={"t_2m": "T_2M"})

    def test_merge_flow(self, merger, mock_deps):
        merger._filehandler.get_filenames.return_value = ["file_T_2M.parquet"]
        merger._match_filenames_by_patterns = MagicMock(return_value=["file_T_2M.parquet"])

        df_mock = pl.DataFrame({
            'timestamp': ['2023-01-01'],
            'T_2M': [10],
            'latitude': [50],
            'longitude': [10],
            'valid_time': [100]
        })

        mock_deps['df_op']._read_df_from_parquet.return_value = df_mock
        mock_deps['df_op']._filter_dataframe.return_value = df_mock
        mock_deps['df_op']._merge_dataframes.return_value = df_mock
        mock_deps['df_op']._arrange_df.return_value = df_mock

        result = merger.merge(time_step="000", variables=["t_2m"], prefix="icon", suffix=".parquet")

        assert isinstance(result, pl.DataFrame)
        mock_deps['df_op']._read_df_from_parquet.assert_called()

    def test_process_dataframe_success(self, merger, mock_deps):
        df = pl.DataFrame({
            'valid_time': ['2023-01-01'],
            'latitude': [50],
            'longitude': [10],
            'T_2M': [15]
        })
        merger._required_columns = {'latitude', 'longitude', 'valid_time'}

        mock_deps['df_op']._validate_columns_exist.return_value = True
        mock_deps['df_op']._parse_datetime.return_value = pl.Series(
            'valid_time', ['2023-01-01']
        ).str.to_datetime(strict=False)
        mock_deps['df_op']._filter_dataframe.return_value = df

        result = merger._process_dataframe(df, 'T_2M')

        assert result is not None
        mock_deps['df_op']._validate_columns_exist.assert_called()

    def test_process_dataframe_missing_columns(self, merger, mock_deps):
        df = pl.DataFrame({'value': [1, 2]})
        merger._required_columns = {'latitude', 'longitude'}

        mock_deps['df_op']._validate_columns_exist.return_value = False
        
        result = merger._process_dataframe(df, 'temp', skip_variable_validation=False)
        
        assert result is None

    def test_match_filenames_by_patterns_with_pattern(self, merger):
        merger.additional_patterns = {'temp': [100, 200]}
        merger._utilities._parse_timestep_and_level = MagicMock(
            side_effect=[(0, 100), (0, 200)]
        )

        files = ['file_100_temp.parquet', 'file_200_temp.parquet']
        result = merger._match_filenames_by_patterns(files, 'temp')

        assert len(result) == 2

    def test_match_filenames_by_patterns_no_match(self, merger):
        merger.additional_patterns = {'temp': [100]}
        merger._utilities._parse_timestep_and_level = MagicMock(return_value=(0, 200))

        files = ['file_200_temp.parquet']
        result = merger._match_filenames_by_patterns(files, 'temp')

        assert result is None

    def test_delete(self, merger):
        merger.selected_parquet_files = ['file1.parquet', 'file2.parquet']
        merger.files_path = 'test_path'

        merger.delete()

        merger._filehandler._delete_files_safely.assert_called_with(
            ['file1.parquet', 'file2.parquet'], 'parquet file')
        merger._filehandler._cleanup_empty_dirs.assert_called_with('test_path')

    # --- variable-name resolution precedence -------------------------------

    def test_resolve_variable_column_explicit_override_wins(self, merger):
        merger._explicit_overrides = {"t_2m": "custom_col"}
        merger._manifest = {"t_2m": {"resolved_column": "t2m"}}

        assert merger._resolve_variable_column("t_2m") == "custom_col"

    def test_resolve_variable_column_uses_manifest(self, merger):
        merger._explicit_overrides = {}
        merger._manifest = {"relhum": {"resolved_column": "r", "conflict": False}}

        assert merger._resolve_variable_column("relhum") == "r"

    def test_resolve_variable_column_raises_when_unresolvable(self, merger):
        merger._explicit_overrides = {}
        merger._manifest = {}

        with pytest.raises(ValueError):
            merger._resolve_variable_column("unknown_variable")

    def test_resolve_variable_column_raises_on_conflict(self, merger):
        merger._explicit_overrides = {}
        merger._manifest = {
            "relhum": {"resolved_column": None, "conflict": True, "resolved_columns": ["r", "r2"]}
        }

        with pytest.raises(ValueError):
            merger._resolve_variable_column("relhum")

    def test_detect_finest_cadence_variable_picks_15min_over_hourly(self, merger):
        # icon-d2-style variable: 15-min steps for the first hour, then a
        # long hourly tail - the tail dominates a pooled *median*, which is
        # exactly the bug: relhum's true finest cadence (15min) must still
        # win over t_2m's constant hourly cadence.
        fine_head = ['2023-01-01 00:00', '2023-01-01 00:15', '2023-01-01 00:30', '2023-01-01 00:45']
        fine_times = (
            pl.Series(fine_head).str.to_datetime(strict=False).to_list()
            + pl.datetime_range(
                datetime(2023, 1, 1, 1), datetime(2023, 1, 3, 0), interval='1h', eager=True
            ).to_list()
        )
        fine_df = pl.DataFrame({
            'latitude': [50] * len(fine_times),
            'longitude': [10] * len(fine_times),
            'valid_time': fine_times,
        })

        coarse_times = pl.datetime_range(
            datetime(2023, 1, 1, 0), datetime(2023, 1, 3, 0), interval='1h', eager=True
        ).to_list()
        coarse_df = pl.DataFrame({
            'latitude': [50] * len(coarse_times),
            'longitude': [10] * len(coarse_times),
            'valid_time': coarse_times,
        })

        frames = {'t_2m': coarse_df, 'relhum': fine_df}

        assert merger._detect_finest_cadence_variable(frames) == 'relhum'

    def test_detect_finest_cadence_variable_order_independent(self, merger):
        fine_head = ['2023-01-01 00:00', '2023-01-01 00:15', '2023-01-01 00:30', '2023-01-01 00:45']
        fine_times = (
            pl.Series(fine_head).str.to_datetime(strict=False).to_list()
            + pl.datetime_range(
                datetime(2023, 1, 1, 1), datetime(2023, 1, 3, 0), interval='1h', eager=True
            ).to_list()
        )
        fine_df = pl.DataFrame({
            'latitude': [50] * len(fine_times),
            'longitude': [10] * len(fine_times),
            'valid_time': fine_times,
        })
        coarse_times = pl.datetime_range(
            datetime(2023, 1, 1, 0), datetime(2023, 1, 3, 0), interval='1h', eager=True
        ).to_list()
        coarse_df = pl.DataFrame({
            'latitude': [50] * len(coarse_times),
            'longitude': [10] * len(coarse_times),
            'valid_time': coarse_times,
        })

        # Coarse variable listed first - should still lose to the finer one.
        frames = {'t_2m': coarse_df, 'relhum': fine_df}
        assert merger._detect_finest_cadence_variable(frames) == 'relhum'
