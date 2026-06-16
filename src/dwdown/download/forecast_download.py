import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from urllib.parse import urljoin, urlparse

import requests
from lxml import html

from dwdown.utils.date_time_utilis import DateHandler, TimeHandler
from dwdown.utils.file_handling import FileHandler
from dwdown.utils.general_utilis import Utilities
from dwdown.utils.log_handling import LogHandler
from dwdown.utils.network_handling import SessionHandler


class ForecastDownloader:
    def __init__(
            self,
            model: str | None = None,
            forecast_run: str| None = None,
            variable: str| None = None,
            grid: str| None = None,
            files_path: str | None = None,
            log_files_path: str | None = None,
            delay: int | float = 1,
            n_jobs: int = 1,
            retry: int = 0,
            timeout: int = 30,
            url: str | None = None,
            base_url: str | None = None,
            xpath_files: str | None = None,
            xpath_meta_data: str | None = None
    ):
        """
        Initializes the ForecastDownloader with the URL and an optional delay.

        :param url: Full URL to fetch data from (following five parameters are
         NOT needed and will be overwritten).
        :param base_url: Base URL to fetch data from (following four parameters
         are needed to build full URL).
        :param model: The NWP model name, e.g. icon-d2, icon-eu, ...
        :param grid: The model grid [regular-lat-lon | icosahedral].
        :param forecast_run: The forecast run in the 3-hourly assimilation
         cycle, e.g. 00, 03, 06, ..., 21.
        :param variable: The single-level model fields that should be
         downloaded, e.g. t_2m, tmax_2m, clch, pmsl, ...
        :param retry: If True, retry failed downloads sequentially.
        :param timeout: Timeout for both the connect and the read timeouts.
        :param delay: Optional delay between downloads (in seconds).
        :param n_jobs: Number of worker threads for parallel downloading.
        :param files_path: Directory to save downloaded files.
        :param log_files_path: Directory to save log files.
        :param xpath_files: XPath expression to extract filenames from the HTML.
        :param xpath_meta_data: XPath expression to extract meta data strings
         from the HTML.
        """
        self.model = model
        self.forecast_run = forecast_run
        self.variable = variable
        self.grid = grid

        self.files_path = os.path.normpath(files_path or "download_files")
        self.log_files_path = os.path.normpath(log_files_path or "log_files")

        self._delay = delay
        self._n_jobs = n_jobs
        self._retry = retry
        self._timeout = timeout

        self._xpath_files = xpath_files or "/html/body/pre//a/@href"
        self._xpath_meta_data = xpath_meta_data or "//pre/text()"

        self._utilities = Utilities()
        self._timehandler = TimeHandler()

        # Initialize Logger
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
        self._filehandler._ensure_directories_exist(
            [self.files_path, self.log_files_path]
        )

        # Initialize Session
        self._sessionhandler = SessionHandler(
            num_retries=5,
            backoff_factor=2,
            status_forcelist=(429, 500, 502, 503, 504)
        )
        self._session = self._sessionhandler.get_session()

        self._base_url = base_url or "https://opendata.dwd.de/weather/nwp"
        if url:
            self.url = url
        elif all((self._base_url, self.model, self.forecast_run, self.variable)):
            self.url = f"{self._base_url}/{self.model}/grib/{self.forecast_run}/{self.variable}/"
        else:
            raise ValueError(
                "Either a full URL (:param 'url') or all components"
                " (:param 'base_url', 'model', 'forecast_run', 'variable')"
                " must be provided.")

        self.downloaded_files = []
        self._downloaded_files_paths = []
        self.failed_files = []
        self.corrupted_files = []

        self.download_links = []
        self._raw_filenames = []
        self.filtered_filenames = []
        self.remote_file_sizes: dict[str, int] = {}

    def _get_filenames_from_url(self) -> list[str]:
        """
        Fetches filenames from the URL using an XPath expression.

        :return: A list of filenames extracted from the URL.
         Returns an empty list if the request fails or no filenames are found.
        """
        try:
            response = self._session.get(self.url, timeout=self._timeout)
            response.raise_for_status()
            tree = html.fromstring(response.content)
            filenames = tree.xpath(self._xpath_files)
            return filenames
        except requests.exceptions.RequestException as e:
            self._logger.error(f"Failed to fetch filenames from {self.url}: {e}")
            return []

    @staticmethod
    def _get_variable_from_link(link: str) -> str:
        """
        Extracts the variable name from the link using URL parsing.

        :param link: The URL from which to extract the variable name.
        :return: The extracted variable name. Returns an empty string if the
         variable name cannot be determined.
        """
        parsed_url = urlparse(link)
        is_directory = parsed_url.path.endswith('/')
        path_components = parsed_url.path.strip('/').split('/')

        if not path_components:
            return ''

        if is_directory:
             return path_components[-1]
        else:
             return path_components[-2] if len(path_components) > 1 else ''

    def get_data_dates(
            self,
            url: str | None = None,
            date_pattern: str | None = None
    ) -> tuple[datetime, datetime]:
        """
        Fetches and parses dates from the URL.

        :param url: The URL from which to fetch the dates. If None, uses the
         default URL of the instance.
        :param date_pattern: A regex pattern to use for parsing dates.
         If None, uses a default pattern.
        :return: A tuple containing the minimum and maximum dates parsed
         from the URL.
        """
        response = self._session.get(url or self.url, timeout=self._timeout)
        response.raise_for_status()

        tree = html.fromstring(response.content)
        raw_meta_data = tree.xpath(self._xpath_meta_data)

        fixed_dates = self._datehandler._fix_date_format(raw_meta_data)
        cleaned_dates = [
            re.sub(r'\s+', '', date.replace(' -', ''))
            for date in fixed_dates]

        parsed_dates = self._datehandler._parse_dates(
            cleaned_dates, date_pattern
        )

        return min(parsed_dates), max(parsed_dates)

    def get_remote_file_sizes(
            self,
            url: str | None = None,
            filenames: list[str] | None = None,
    ) -> dict[str, int]:
        """
        Fetches remote file sizes (in bytes) from the directory index.

        :param url: The URL to fetch the listing from. Defaults to the
         instance URL.
        :param filenames: If provided, restrict the result to these
         filenames (matched against the href in the index). If None,
         returns sizes for all files listed.
        :return: A dict mapping filename to size in bytes. Directories
         (hrefs ending in "/") and entries without a parseable size are
         skipped.
        """
        response = self._session.get(url or self.url, timeout=self._timeout)
        response.raise_for_status()

        return self._filehandler._parse_remote_file_sizes(response.content, filenames)

    @staticmethod
    def _set_grid_filter(grid: str | None) -> list:
        """
        Sets the grid filter based on the provided grid type.

        :param grid: The type of grid, either 'icosahedral' or 'regular'.
        :return: A list containing the grid type if valid, otherwise an empty list.
        :raises ValueError: If the grid type is not 'icosahedral' or 'regular'.
        """
        if grid is None:
            return []
        elif grid in ['icosahedral', 'regular']:
            return [grid]
        else:
            raise ValueError(
                f"Parameter 'grid' must be either 'icosahedral' or 'regular'."
                f" Got {grid}")

    def get_links(
            self,
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            additional_patterns: dict | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            timesteps: list[int] | None = None,
    ) -> list[str]:
        """
        Generates download links based on the provided filters.

        :param prefix: The prefix that filenames should start with.
         Defaults to the model name.
        :param suffix: The suffix that filenames should end with.
         Defaults to ".grib2.bz2".
        :param include_pattern: A list of regex patterns that filenames should
         match. If None, no inclusion filtering is applied.
        :param exclude_pattern: A list of regex patterns that filenames should
         not match. If None, no exclusion filtering is applied.
        :param additional_patterns: Additional patterns for filtering.
        :param skip_time_step_filtering_variables: Variables to skip timestep filtering.
        :param timesteps: Explicit list of integer timesteps to include (e.g.
         ``[0, 1, 2, ..., 78, 81, 84, ..., 180]``). Pass None to skip
         timestep filtering entirely. Use ``DWDSourceCatalog`` to obtain the
         server-verified list for a given model and variable.
        :return: A list of download links that match the specified filters.
        """
        prefix = prefix or self.model
        suffix = suffix or ".grib2.bz2"

        include_pattern = self._utilities._string_to_list(include_pattern)
        exclude_pattern = self._utilities._string_to_list(exclude_pattern)

        include_pattern += self._set_grid_filter(self.grid)

        filenames = self._get_filenames_from_url()
        if not filenames:
            return []

        timestep_strings = self._datehandler._format_timesteps(timesteps)

        filtered_filenames = self._filehandler._simple_filename_filter(
            filenames=filenames,
            prefix=prefix,
            suffix=suffix,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            skip_time_step_filtering_variables=skip_time_step_filtering_variables,
            timesteps=timestep_strings
        )

        filtered_filenames = [
            urljoin(self.url, file) for file in filtered_filenames
        ]

        # Use static method from FileHandler (class or instance is fine for static)
        filtered_filenames = self._filehandler._advanced_filename_filter(
            filenames=filtered_filenames,
            patterns=additional_patterns,
            variables=self.variable if self.variable is None
            else self._utilities._string_to_list(self.variable)
        )

        self.download_links = filtered_filenames
        self._raw_filenames = filenames
        self.filtered_filenames = filtered_filenames

        try:
            basenames = [os.path.basename(link) for link in self.download_links]
            self.remote_file_sizes = self.get_remote_file_sizes(filenames=basenames)
        except requests.exceptions.RequestException as e:
            self._logger.warning(f"Failed to fetch remote file sizes: {e}")
            self.remote_file_sizes = {}

        return self.download_links

    def _download_file(
            self,
            link: str,
            check_for_existence: bool
    ) -> bool:
        """
        Downloads a file from the given link.

        :param link: The URL of the file to download.
        :param check_for_existence: If True, checks if the file already exists
         in the download directory and skips the download if it does.
        :return: True if the file was successfully downloaded or already exists,
         False if the download failed.
        """
        try:
            filename = os.path.basename(link)

            if all((self.forecast_run, self.variable)):
                files_path = os.path.join(
                    self.files_path, self.forecast_run, self.variable
                )
                downloaded_file_path = os.path.join(files_path, filename)
                self._filehandler._ensure_directory_exists(files_path)
            else:
                downloaded_file_path = os.path.join(self.files_path, filename)
            downloaded_file_path = os.path.normpath(downloaded_file_path)

            expected_size = self.remote_file_sizes.get(filename)

            # Check if file already exists
            if check_for_existence and os.path.exists(downloaded_file_path):
                if self._filehandler._verify_file_size(downloaded_file_path, expected_size):
                    self._logger.info(f"Skipping {filename}, file already exists.")
                    self._downloaded_files_paths.append(downloaded_file_path)
                    return True  # Treat as successful since the file is already present
                self._logger.warning(
                    f"{filename} exists but size mismatch — re-downloading."
                )

            # Respect the delay between downloads
            if self._delay > 0:
                time.sleep(self._delay)

            response = self._session.get(
                link, stream=True, timeout=self._timeout
            )
            response.raise_for_status()  # Raise an error for bad responses

            # Download the file in chunks
            with open(downloaded_file_path, "wb") as file:
                for chunk in response.iter_content(1024):
                    file.write(chunk)

            if not self._filehandler._verify_file_size(downloaded_file_path, expected_size):
                local_size = os.path.getsize(downloaded_file_path)
                self._logger.warning(
                    f"Size mismatch for {filename}: expected {expected_size},"
                    f" got {local_size} (possible corruption)."
                )
                if link not in self.corrupted_files:
                    self.corrupted_files.append(link)
                return False

            self._logger.info(f"Downloaded: {filename}")
            self._downloaded_files_paths.append(downloaded_file_path)
            return True

        except requests.exceptions.RequestException as e:
            self._logger.error(f"Failed to download {filename}: {e}")
            return False

    def download(self, check_for_existence: bool = False) -> None:
        """
        Downloads files from the generated links.

        :param check_for_existence: If True, checks if the file already exists
        in the download directory and skips the download if it does.
        """
        if not self.download_links:
            self._logger.warning(
                "No files to download. Please fetch links first.")
            return

        # Step 1: Parallel Download Attempt
        with ThreadPoolExecutor(max_workers=self._n_jobs) as executor:
            futures = {executor.submit(
                self._download_file, link, check_for_existence
            ): link for link in self.download_links}

            for future in as_completed(futures):
                link = futures[future]
                try:
                    if future.result():
                        self.downloaded_files.append(link)
                    else:
                        self.failed_files.append(link)
                except Exception as e:
                    self._logger.error(
                        f"Unexpected error downloading {link}: {e}")
                    self.failed_files.append(link)

        self._logger.info(
            f"Downloaded {len(self.downloaded_files)} files successfully."
        )
        if self.failed_files:
            self._logger.warning(
                f"{len(self.failed_files)} downloads failed initially."
            )

        # Step 2: Retry Failed Downloads
        if self._retry > 0 and self.failed_files:
            self._logger.warning(
                f"Retrying {len(self.failed_files)}"
                f" failed downloads up to {self._retry} times...")

            for link in self.failed_files[:]:  # Iterate over a copy to allow modification
                retry_count = 0
                while retry_count < self._retry:
                    try:
                        if self._download_file(link, check_for_existence):
                            self.downloaded_files.append(link)
                            self.failed_files.remove(link)  # Remove from failed list
                            if link in self.corrupted_files:
                                self.corrupted_files.remove(link)
                            break  # Exit retry loop if download succeeds
                        retry_count += 1
                    except Exception as e:
                        self._logger.error(
                            f"Retry {retry_count} failed for {link}: {e}")
                        retry_count += 1

        # Step 3: Write log files
        if self.failed_files:
            self._logger.error(
                f"Failed to download {len(self.failed_files)}"
                f" files after {self._retry} retries.")
        else:
            if self._retry > 0:
                self._logger.info(
                    f"All downloads completed successfully"
                    f" after {self._retry} retries.")
            else:
                self._logger.info("All downloads completed successfully.")

        if self.corrupted_files:
            self._logger.warning(
                f"{len(self.corrupted_files)} files still have size mismatches"
                f" after retries (possible corruption)."
            )

        variable = self._get_variable_from_link(self.url)

        self._loghandler._write_log_file(
            self.downloaded_files, "downloaded_files", variable
        )
        self._loghandler._write_log_file(
            self.failed_files, "failed_files", variable
        )
        self._loghandler._write_log_file(
            self.corrupted_files, "corrupted_files", variable
        )

    def delete(self) -> None:
        """
        Deletes local files after successful download.

        :return: None
        """
        self._filehandler._delete_files_safely(
            self._downloaded_files_paths, "downloaded file"
        )
        self._filehandler._cleanup_empty_dirs(self.files_path)
