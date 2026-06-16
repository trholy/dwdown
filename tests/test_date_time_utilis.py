import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

from dwdown.utils import DateHandler, TimeHandler


class TestDateHandler(unittest.TestCase):

    def setUp(self):
        self.handler = DateHandler()

    def test_fix_date_format(self):
        # Tests _fix_date_format correctly normalizes various raw date string formats
        raw_dates = ["12Jan2020", "15 03 2021", "   01Feb2022  ", "23 09 2020   15786214"]
        expected = ["12 Jan2020", "15-03-2021", "01 Feb2022", "23-09-2020"]
        self.assertEqual(self.handler._fix_date_format(raw_dates), expected)


    def test_fix_date_format_empty_and_whitespace(self):
        # Tests _fix_date_format returns an empty list when input contains only whitespace
        self.assertEqual(self.handler._fix_date_format(["   "]), [])


    def test_parse_dates_valid(self):
        # Tests _parse_dates converts valid date strings into datetime objects
        valid_dates = ["01-Jan-2020-10:00:00", "02-Feb-2021-15:30:45"]
        result = self.handler._parse_dates(valid_dates)
        self.assertIsInstance(result[0], datetime)
        self.assertEqual(len(result), 2)


    def test_parse_dates_invalid(self):
        # Tests _parse_dates returns empty list and logs info for invalid date strings
        mock_logger = MagicMock()
        self.handler._logger = mock_logger
        invalid_dates = ["32-Jan-2020-10:00:00", "bad-date"]
        
        result = self.handler._parse_dates(invalid_dates)
        
        self.assertEqual(result, [])
        self.assertTrue(mock_logger.info.called)
        self.assertIn("Skipping invalid date format", str(mock_logger.info.call_args))


    def test_format_timesteps_explicit_list(self):
        result = self.handler._format_timesteps([0, 3, 6])
        self.assertEqual(result, ["_000_", "_003_", "_006_"])

    def test_format_timesteps_none_returns_none(self):
        self.assertIsNone(self.handler._format_timesteps(None))

    def test_format_timesteps_unsorted_input(self):
        result = self.handler._format_timesteps([81, 0, 48])
        self.assertEqual(result, ["_000_", "_048_", "_081_"])

    def test_format_timesteps_empty_list_returns_empty_list(self):
        # An empty list is distinct from None: it formats to [], which then
        # makes _mock_time_steps/_simple_filename_filter reject every file
        # (any(...) over an empty iterable is False), unlike None which skips
        # timestep filtering entirely.
        self.assertEqual(self.handler._format_timesteps([]), [])

    def test_format_timesteps_sparse_list(self):
        # Sparse (non-continuous) list — exactly the ICON 1h→3h schedule pattern
        ts = list(range(79)) + list(range(81, 181, 3))
        result = self.handler._format_timesteps(ts)
        self.assertIn("_078_", result)
        self.assertIn("_081_", result)
        self.assertNotIn("_079_", result)
        self.assertNotIn("_080_", result)


class TestTimeHandler(unittest.TestCase):

    def setUp(self):
        self.handler = TimeHandler()

    @patch("dwdown.utils.date_time_utilis.datetime")
    def test_get_current_date_defaults(self, mock_datetime):
        # Test get_current_date returns default formatted date string with zeroed time
        now = datetime(2023, 1, 1, 15, 30)
        mock_datetime.now.return_value = now
        result = self.handler.get_current_date()
        self.assertEqual(result, "2023_01_01_00_00")

    @patch("dwdown.utils.date_time_utilis.datetime")
    def test_get_current_date_include_time(self, mock_datetime):
        now = datetime(2023, 5, 5, 14, 20)
        mock_datetime.now.return_value = now
        
        result = self.handler.get_current_date(time_of_day=True)
        self.assertTrue(result.endswith("_14_20"))

    def test_get_current_date_as_datetime(self):
        # Test get_current_date returns datetime object with hour set to zero when convert_to_str=False
        result = self.handler.get_current_date(convert_to_str=False)
        self.assertIsInstance(result, datetime)
        self.assertEqual(result.hour, 0)

    def test_get_current_date_custom_format(self):
        # Test get_current_date returns string formatted with a custom date format
        result = self.handler.get_current_date(date_format="%Y/%m/%d", convert_to_str=True)
        self.assertRegex(result, r"\d{4}/\d{2}/\d{2}")

    def test_format_datetime_valid(self):
        # Test _format_datetime formats datetime correctly with valid format string
        dt = datetime(2023, 7, 1, 12, 0)
        result = self.handler._format_datetime(dt, "%Y-%m-%d")
        self.assertEqual(result, "2023-07-01")


if __name__ == "__main__":
    unittest.main()
