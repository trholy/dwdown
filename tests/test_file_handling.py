import os
import unittest
from unittest.mock import MagicMock, call, mock_open, patch

from dwdown.utils.file_handling import FileHandler


class TestFileHandler(unittest.TestCase):

    def setUp(self):
        self.mock_log_handler = MagicMock()
        self.mock_logger = MagicMock()
        self.mock_log_handler.get_logger.return_value = self.mock_logger
        self.mock_utilities = MagicMock()
        # Default behavior for _string_to_list to avoid breaking simple filter
        self.mock_utilities._string_to_list.side_effect = lambda x, flatten=False: [x] if isinstance(x, str) else (x if x else [])
        
        self.handler = FileHandler(log_handler=self.mock_log_handler, utilities=self.mock_utilities)

    @patch("dwdown.utils.file_handling.os.path.exists")
    @patch("dwdown.utils.file_handling.os.makedirs")
    def test__ensure_directory_exists_creates_if_not_exists(self, mock_makedirs, mock_exists):
        # Directory does not exist, should create
        mock_exists.return_value = False
        path = "/some/path"
        norm_path = os.path.normpath(path)
        
        self.handler._ensure_directory_exists(path)
        
        mock_exists.assert_called_once_with(norm_path)
        mock_makedirs.assert_called_once_with(norm_path, exist_ok=True)

    @patch("dwdown.utils.file_handling.os.path.exists")
    @patch("dwdown.utils.file_handling.os.makedirs")
    def test__ensure_directory_exists_skips_if_exists(self, mock_makedirs, mock_exists):
        # Directory exists, should not create
        mock_exists.return_value = True
        path = "/exists/path"
        self.handler._ensure_directory_exists(path)
        mock_makedirs.assert_not_called()

    @patch.object(FileHandler, "_ensure_directory_exists")
    def test__ensure_directories_exist_calls_for_all(self, mock_ensure_dir):
        paths = ["/path/one", "/path/two"]
        self.handler._ensure_directories_exist(paths)
        self.assertEqual(mock_ensure_dir.call_count, 2)
        mock_ensure_dir.assert_has_calls([call("/path/one"), call("/path/two")])

    @patch("dwdown.utils.file_handling.os.scandir")
    def test__search_directory_finds_files_and_recurse_dirs(self, mock_scandir):
        # Mock a file in the root directory
        file_entry = MagicMock()
        file_entry.is_file.return_value = True
        file_entry.is_dir.return_value = False
        file_entry.path = os.path.normpath("/dir/file.txt")

        # Mock a subdirectory in the root directory
        dir_entry = MagicMock()
        dir_entry.is_file.return_value = False
        dir_entry.is_dir.return_value = True
        dir_entry.path = os.path.normpath("/dir/subdir")

        # Mock a file inside the subdirectory
        sub_file_entry = MagicMock()
        sub_file_entry.is_file.return_value = True
        sub_file_entry.is_dir.return_value = False
        sub_file_entry.path = os.path.normpath("/dir/subdir/file2.txt")

        # Normalized paths for reliable comparison
        root_dir = os.path.normpath("/dir")
        sub_dir = os.path.normpath("/dir/subdir")

        # Return different directory contents based on the scanned path
        def scandir_side_effect(path):
            path = os.path.normpath(path)
            if path == root_dir:
                return [file_entry, dir_entry]
            elif path == sub_dir:
                return [sub_file_entry]
            return []

        mock_scandir.side_effect = scandir_side_effect

        # Flatten nested lists produced by recursive directory traversal
        def flatten_mock(obj):
            if isinstance(obj, list):
                flat = []
                for item in obj:
                    flat.extend(flatten_mock(item))
                return flat
            return [obj]

        self.mock_utilities._flatten_list.side_effect = flatten_mock

        # Execute directory search with recursion and suffix filtering
        result = self.handler._search_directory("/dir", suffix=".txt")

        # Expected files found in root and subdirectory
        expected = [
            os.path.normpath("/dir/file.txt"),
            os.path.normpath("/dir/subdir/file2.txt")
        ]

        # Compare results ignoring order
        self.assertCountEqual(result, expected)

    def test__simple_filename_filter_various_conditions(self):
        filenames = [
            "/prefix_file_suffix.txt",
            "/prefix_file_other.log",
            "/skipvar/file1.txt",
            "/prefix_include_exclude_suffix.txt"
        ]
        # Normalize input filenames for the test logic to match
        filenames = [os.path.normpath(f) for f in filenames]
        
        prefix = "/prefix"
        suffix = ".txt"
        include_pattern = ["include"]
        exclude_pattern = ["exclude"]
        skip_vars = ["skipvar"]
        timesteps = ["file"]
        
        # We need self._utilities._string_to_list to return these lists
        self.mock_utilities._string_to_list.side_effect = lambda x: [x] if isinstance(x, str) else (x if x else [])

        # Filename 0 starts with prefix and ends with suffix, but doesn't include 'include' pattern => excluded
        # Filename 1 does not end with suffix => excluded
        # Filename 2's parent dir is skipvar (should be included)
        # Filename 3 matches prefix, suffix, include, exclude pattern => excluded because of exclude

        if os.name == 'nt':
            prefix = os.path.normpath(prefix)
            
        filtered = self.handler._simple_filename_filter(
            filenames,
            prefix=prefix,
            suffix=suffix,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            skip_time_step_filtering_variables=skip_vars,
            timesteps=timesteps,
            norm_path=True
        )

        match_skipvar = filenames[2]
        
        self.assertIn(match_skipvar, filtered)
        self.assertNotIn(filenames[0], filtered)
        self.assertNotIn(filenames[3], filtered)

    def test__simple_filename_filter_empty_timesteps_excludes_everything(self):
        # timesteps=[] (as produced by _format_timesteps([])) is distinct from
        # timesteps=None: any(ts in filename for ts in []) is always False, so
        # every file is excluded unless mock_time_steps=True.
        filenames = [os.path.normpath("/prefix_000_file.txt")]
        self.mock_utilities._string_to_list.side_effect = lambda x: [x] if isinstance(x, str) else (x if x else [])

        filtered = self.handler._simple_filename_filter(
            filenames,
            prefix=os.path.normpath("/prefix"),
            suffix=".txt",
            timesteps=[],
        )

        self.assertEqual(filtered, [])

    def test__advanced_filename_filter_no_filters_returns_all(self):
        files = [os.path.normpath("/var1/file_1_var1.txt"), os.path.normpath("/var2/file_2_var2.txt")]
        result = FileHandler._advanced_filename_filter(files)
        self.assertEqual(result, files)

    def test__advanced_filename_filter_with_variables_only(self):
        files = [
            os.path.normpath("/var1/file_1_var1.txt"),
            os.path.normpath("/var2/file_2_var2.txt"),
            os.path.normpath("/var3/file_3_var3.txt")
        ]
        variables = ["var1", "var3"]
        filtered = FileHandler._advanced_filename_filter(files, variables=variables)
        self.assertIn(files[0], filtered)
        self.assertIn(files[2], filtered)
        self.assertNotIn(files[1], filtered)

    def test__advanced_filename_filter_with_patterns_only(self):
        files = [
            os.path.normpath("/var1/file_1_var1.txt"),
            os.path.normpath("/var1/file_2_var1.txt"),
            os.path.normpath("/var2/file_15_var2.txt")
        ]
        patterns = {
            "var1": [1],
            "var2": [15]
        }
        filtered = FileHandler._advanced_filename_filter(files, patterns=patterns)
        self.assertIn(files[0], filtered)
        self.assertIn(files[2], filtered)
        self.assertIn(files[1], filtered)  # Because of a logic detail: file appended anyway

    def test__advanced_filename_filter_with_both(self):
        files = [
            os.path.normpath("/var1/file_1_var1.txt"),
            os.path.normpath("/var1/file_2_var1.txt"),
            os.path.normpath("/var2/file_15_var2.txt"),
            os.path.normpath("/var3/file_3_var3.txt")
        ]
        variables = ["var1", "var2"]
        patterns = {"var1": [1], "var2": [15]}
        filtered = FileHandler._advanced_filename_filter(files, variables=variables, patterns=patterns)
        self.assertIn(files[0], filtered)
        self.assertIn(files[2], filtered)
        self.assertNotIn(files[1], filtered)
        self.assertNotIn(files[3], filtered)

    def test__verify_file_size_none_expected_returns_true(self):
        self.assertTrue(FileHandler._verify_file_size("/some/file.bin", None))

    @patch("dwdown.utils.file_handling.os.path.getsize", return_value=100)
    def test__verify_file_size_matches(self, mock_getsize):
        self.assertTrue(FileHandler._verify_file_size("/some/file.bin", 100))

    @patch("dwdown.utils.file_handling.os.path.getsize", return_value=50)
    def test__verify_file_size_mismatch(self, mock_getsize):
        self.assertFalse(FileHandler._verify_file_size("/some/file.bin", 100))

    def test__parse_remote_file_sizes_extracts_sizes(self):
        content = (
            b"<html><body><pre>"
            b'<a href="file1.grib2.bz2">file1.grib2.bz2</a>          15-Jun-2026 00:43:46              670576\n'
            b'<a href="file2.grib2.bz2">file2.grib2.bz2</a>          15-Jun-2026 00:43:46              123456\n'
            b"</pre></body></html>"
        )

        sizes = FileHandler._parse_remote_file_sizes(content)

        self.assertEqual(sizes, {"file1.grib2.bz2": 670576, "file2.grib2.bz2": 123456})

    def test__parse_remote_file_sizes_filters_by_filenames(self):
        content = (
            b"<html><body><pre>"
            b'<a href="file1.grib2.bz2">file1.grib2.bz2</a>          15-Jun-2026 00:43:46              670576\n'
            b'<a href="file2.grib2.bz2">file2.grib2.bz2</a>          15-Jun-2026 00:43:46              123456\n'
            b"</pre></body></html>"
        )

        sizes = FileHandler._parse_remote_file_sizes(content, filenames=["file1.grib2.bz2"])

        self.assertEqual(sizes, {"file1.grib2.bz2": 670576})

    def test__parse_remote_file_sizes_skips_directories(self):
        content = (
            b"<html><body><pre>"
            b'<a href="subdir/">subdir/</a>          15-Jun-2026 00:43:46              -\n'
            b'<a href="file1.grib2.bz2">file1.grib2.bz2</a>          15-Jun-2026 00:43:46              670576\n'
            b"</pre></body></html>"
        )

        sizes = FileHandler._parse_remote_file_sizes(content)

        self.assertEqual(sizes, {"file1.grib2.bz2": 670576})

    @patch("builtins.open", new_callable=mock_open, read_data=b"abc")
    def test__calculate_md5_returns_correct_hash(self, mock_file):
        # MD5 for 'abc' is '900150983cd24fb0d6963f7d28e17f72'
        file_path = "/some/file.txt"
        norm_file_path = os.path.normpath(file_path)
        md5 = FileHandler._calculate_md5(file_path)
        self.assertEqual(md5, "900150983cd24fb0d6963f7d28e17f72")
        mock_file.assert_called_once_with(norm_file_path, "rb")

    @patch("dwdown.utils.file_handling.os.remove")
    def test__delete_files_safely_success_and_exceptions(self, mock_remove):
        files = ["/path/file1.txt", "/path/file2.txt"]
        norm_files = [os.path.normpath(f) for f in files]

        # Setup os.remove to raise FileNotFoundError on file2
        def side_effect(path):
            if path.endswith("file2.txt"):
                raise FileNotFoundError
        
        mock_remove.side_effect = side_effect

        self.handler._delete_files_safely(files, label="testfile")

        calls = [call(f) for f in norm_files]
        mock_remove.assert_has_calls(calls, any_order=True)
        self.handler._logger.info.assert_called_once_with(
            f"Deleted testfile: {norm_files[0]}"
        )
        self.handler._logger.warning.assert_called_once_with(
            f"Testfile not found: {norm_files[1]}"
        )

    @patch("dwdown.utils.file_handling.os.listdir")
    @patch("dwdown.utils.file_handling.os.rmdir")
    @patch("dwdown.utils.file_handling.os.walk")
    def test__cleanup_empty_dirs_deletes_empty_dirs(self, mock_walk, mock_rmdir, mock_listdir):
        base_path = "/base/path"
        norm_base_path = os.path.normpath(base_path)
        
        # Use normpaths in mock return
        empty_dir = os.path.normpath("/base/path/empty_dir")
        non_empty_dir = os.path.normpath("/base/path/non_empty_dir")
        
        mock_walk.return_value = [
            (norm_base_path, ["empty_dir", "non_empty_dir"], []),
            (empty_dir, [], []),
            (non_empty_dir, [], []),
        ]

        def listdir_side_effect(path):
            if path == empty_dir:
                return []
            else:
                return ["file"]

        mock_listdir.side_effect = listdir_side_effect

        self.handler._cleanup_empty_dirs(base_path)

        mock_rmdir.assert_called_once_with(empty_dir)
        self.handler._logger.info.assert_called_once_with(
            f"Deleted directory: {empty_dir}")

    @patch("dwdown.utils.file_handling.os.listdir", side_effect=FileNotFoundError)
    @patch("dwdown.utils.file_handling.os.walk", return_value=[(os.path.normpath("/base"), ["dir"], [])])
    def test__cleanup_empty_dirs_handles_file_not_found(self, mock_walk, mock_listdir):
        self.handler._cleanup_empty_dirs("/base")
        self.handler._logger.warning.assert_called()

    @patch("dwdown.utils.file_handling.os.listdir", side_effect=PermissionError)
    @patch("dwdown.utils.file_handling.os.walk", return_value=[(os.path.normpath("/base"), ["dir"], [])])
    def test__cleanup_empty_dirs_handles_permission_error(self, mock_walk, mock_listdir):
        self.handler._cleanup_empty_dirs("/base")
        self.handler._logger.error.assert_called()

    @patch("dwdown.utils.file_handling.os.listdir", side_effect=OSError("error"))
    @patch("dwdown.utils.file_handling.os.walk", return_value=[(os.path.normpath("/base"), ["dir"], [])])
    def test__cleanup_empty_dirs_handles_os_error(self, mock_walk, mock_listdir):
        self.handler._cleanup_empty_dirs("/base")
        self.handler._logger.error.assert_called()


if __name__ == "__main__":
    unittest.main()
