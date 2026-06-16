import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from dwdown.utils.date_time_utilis import DateHandler, TimeHandler
from dwdown.utils.file_handling import FileHandler
from dwdown.utils.general_utilis import Utilities
from dwdown.utils.log_handling import LogHandler
from dwdown.utils.network_handling import ClientHandler
from dwdown.utils.os_handling import OSHandler


class OSDownloader:
    def __init__(
            self,
            endpoint: str,
            access_key: str,
            secret_key: str,
            files_path: str,
            bucket_name: str,
            secure: bool = True,
            log_files_path: str | None = None,
            delay: int | float = 1,
            n_jobs: int = 1,
            retry: int = 0
    ):
        """
        Initializes the OSDownloader with necessary parameters.

        :param endpoint: The endpoint of the storage service.
        :param access_key: The access key for authentication.
        :param secret_key: The secret key for authentication.
        :param secure: Whether to use secure connection.
        :param files_path: The local path to the files to be downloaded.
        :param bucket_name: The name of the bucket to download files from.
        :param log_files_path: The path to store log files.
        :param delay: Optional delay between downloads (in seconds).
        :param n_jobs: Number of parallel jobs for downloading.
        :param retry: Number of retries for failed downloady.
        """
        self._endpoint = endpoint
        self._access_key = access_key
        self._secret_key = secret_key
        self._secure = secure

        self.files_path = os.path.normpath(files_path or "download_files")
        self.bucket_name = bucket_name
        self.log_files_path = os.path.normpath(log_files_path or "log_files")

        self._delay = delay
        self._n_jobs = n_jobs
        self._retry = retry

        # Initialize Utilities and Date/Time handlers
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

        # Initialize Client
        self._clienthandler = ClientHandler(
            endpoint=self._endpoint,
            access_key=self._access_key,
            secret_key=self._secret_key,
            secure=self._secure
        )
        self._client = self._clienthandler.get_client()

        # Initialize FileHandler
        self._filehandler = FileHandler(
            log_handler=self._loghandler,
            utilities=self._utilities
        )
        self._filehandler._ensure_directory_exists(self.log_files_path)

        # Initialize OSHandler
        self._oshandler = OSHandler(
            log_handler=self._loghandler,
            client=self._client,
            filehandler=self._filehandler
        )

        self.remote_files = []
        self.downloaded_files = []
        self.corrupted_files = []
        self._downloaded_files_paths: list[str] = []

    def _build_download_list(
            self,
            filtered_remote_files: dict[str, tuple[str, int]]
    ) -> list[tuple[str, str, str, int]]:
        """
        Builds a list of files to download.

        :param filtered_remote_files: Dictionary mapping remote paths to
            ``(etag, size)`` tuples.
        :return: A list of tuples (local_file_path, remote_path, etag, size).
        """
        files_to_download = []
        for remote_path, (remote_hash, remote_size) in filtered_remote_files.items():
            self.remote_files.append(remote_path)
            local_file_path = os.path.join(self.files_path, remote_path)
            local_file_path = os.path.normpath(local_file_path)

            # Ensure the directory exists
            self._filehandler._ensure_directory_exists(os.path.dirname(local_file_path))

            # Skip if the file already exists and matches hash and size
            if os.path.exists(local_file_path) and self._oshandler._verify_file_integrity(
                    local_file_path, remote_path, self.bucket_name,
                    remote_hash, remote_size=remote_size
            ):
                self._logger.info(
                    f"Skipping already downloaded file: {remote_path}"
                )
                continue

            files_to_download.append((local_file_path, remote_path, remote_hash, remote_size))
        return files_to_download

    def _download_file(
            self,
            local_file_path: str,
            remote_path: str,
            check_for_existence: bool,
            remote_hash: str,
            remote_size: int,
    ) -> bool:
        """
        Downloads a single file with immediate logging and integrity check.

        :param local_file_path: The path to the local file.
        :param remote_path: The path to the remote file.
        :param check_for_existence: Whether to check for existing files.
        :param remote_hash: The ETag of the remote file.
        :param remote_size: The size of the remote file in bytes.
        :return: True if the file was downloaded successfully, False otherwise.
        """
        try:
            # Respect the delay between downloads
            if self._delay > 0:
                time.sleep(self._delay)

            # Check if file already exists and verify integrity
            if check_for_existence and os.path.exists(local_file_path):
                if self._oshandler._verify_file_integrity(
                        local_file_path, remote_path,
                        self.bucket_name, remote_hash, remote_size=remote_size
                ):
                    self._logger.info(
                        f"Skipping already downloaded file: {remote_path}")
                    return True

            self._client.fget_object(
                self.bucket_name, remote_path, local_file_path
            )

            # Verify integrity after download
            if self._oshandler._verify_file_integrity(
                local_file_path, remote_path, self.bucket_name,
                remote_hash, remote_size=remote_size
            ):
                self._logger.info(f"Successfully downloaded: {remote_path}")
                return True
            else:
                self._logger.warning(
                    f"Hash mismatch: {remote_path} (possible corruption)."
                )
                self.corrupted_files.append(remote_path)
                return False

        except Exception as e:
            self._logger.error(f"Failed to download {remote_path}: {e}")
            self.corrupted_files.append(remote_path)
            return False

    def _log_summary(self) -> None:
        """
        Logs the summary of the download process.
        """
        self._logger.info(
            f"Downloaded {len(self.downloaded_files)} files successfully."
        )
        if self.corrupted_files:
            self._logger.warning(
                f"{len(self.corrupted_files)} files may be corrupted."
            )

        self._loghandler._write_log_file(self.downloaded_files, "downloaded_files")
        self._loghandler._write_log_file(self.corrupted_files, "corrupted_files")

    def download(
            self,
            check_for_existence: bool = False,
            remote_prefix: str | None = None,
            suffix: str | None = None,
            timesteps: list[int] | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            additional_patterns: dict | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            variables: list[str] | None = None
    ) -> None:
        """
        Downloads files from a specified bucket based on given criteria.

        :param check_for_existence: If True, checks if the file already exists
         in the download directory and skips the download if it does.
        :param remote_prefix: Prefix for the folder in the bucket.
        :param suffix: The file extension to filter by.
        :param timesteps: Explicit list of integer timesteps to include (e.g.
         ``[0, 1, 2, ..., 78, 81, 84, ..., 180]``). Pass None to skip
         timestep filtering entirely.
        :param include_pattern: List of patterns to include.
        :param exclude_pattern: List of patterns to exclude.
        :param additional_patterns: Additional patterns for filtering.
        :param skip_time_step_filtering_variables: Variables to skip timestep filtering.
        :param variables: List of variables to filter by.
        :note: Unlike the HTTP downloaders, all failures (network errors and
         integrity mismatches) are collected in ``corrupted_files``; there is
         no separate ``failed_files`` list.
        """
        self._oshandler._ensure_bucket(self.bucket_name)
        remote_files_with_hashes = self._oshandler._fetch_existing_files(
            self.bucket_name, remote_prefix
        )

        include_pattern = self._utilities._string_to_list(include_pattern)
        exclude_pattern = self._utilities._string_to_list(exclude_pattern)

        timestep_strings = self._datehandler._format_timesteps(timesteps)

        filtered_files = self._filehandler._simple_filename_filter(
            filenames=list(remote_files_with_hashes.keys()),
            prefix=remote_prefix,
            suffix=suffix,
            include_pattern=include_pattern,
            exclude_pattern=exclude_pattern,
            skip_time_step_filtering_variables=skip_time_step_filtering_variables,
            timesteps=timestep_strings,
            norm_path=False
        )

        filtered_files = self._filehandler._advanced_filename_filter(
            filenames=filtered_files,
            patterns=additional_patterns,
            variables=variables
        )

        # Filter the remote files with hashes
        filtered_remote_files_with_hashes = {
            k: v for k, v in remote_files_with_hashes.items()
            if k in filtered_files
        }

        if not filtered_remote_files_with_hashes:
            self._logger.info(
                f"No files to download from bucket '{self.bucket_name}'"
                f" with prefix '{remote_prefix}'."
            )
            return  # Exit early if no files

        files_to_download = self._build_download_list(
            filtered_remote_files_with_hashes
        )

        if not files_to_download:
            self._logger.info("All files are already downloaded and verified.")
            return  # Exit early

        self._logger.info(
            f"Starting download of {len(files_to_download)} files...")

        # Parallel Download with Real-time Logging
        # Keep track of all potential downloads to map back for retries
        # dict[local_file_path, (remote_path, remote_hash, remote_size)]
        download_map = {local: (remote, r_hash, r_size) for local, remote, r_hash, r_size in files_to_download}

        with ThreadPoolExecutor(max_workers=self._n_jobs) as executor:
            futures = {
                executor.submit(
                    self._download_file, local, remote,
                    check_for_existence, remote_hash, remote_size): local
                for local, remote, remote_hash, remote_size in files_to_download
            }

            for future in as_completed(futures):
                local_file_path = futures[future]
                
                # Retrieve remote_path from map since we only store local as key for future
                if local_file_path in download_map:
                    remote_path = download_map[local_file_path][0]  # index 0 = remote_path
                else:
                    self._logger.error(
                        f"Could not find metadata for {local_file_path} in download map."
                    )
                    continue

                try:
                    if future.result():
                        self.downloaded_files.append(remote_path)
                        self._downloaded_files_paths.append(local_file_path)
                    else:
                        if remote_path not in self.corrupted_files:
                             self.corrupted_files.append(remote_path)
                except Exception as e:
                    self._logger.error(f"Error downloading {remote_path}: {e}")
                    if remote_path not in self.corrupted_files:
                        self.corrupted_files.append(remote_path)
        
        # Step 4: Retry Failed Downloads
        if self._retry > 0 and self.corrupted_files:
            self._logger.warning(
                f"Retrying {len(self.corrupted_files)}"
                f" failed downloads up to {self._retry} times..."
            )

            # Create a copy to iterate safely
            for remote_path in list(self.corrupted_files):
                target_local_path = None
                target_remote_hash = None
                target_remote_size = 0

                for local, (remote, r_hash, r_size) in download_map.items():
                    if remote == remote_path:
                        target_local_path = local
                        target_remote_hash = r_hash
                        target_remote_size = r_size
                        break

                if not target_local_path:
                    self._logger.error(
                        f"Could not find local path for retry of {remote_path}"
                    )
                    continue

                retry_count = 0
                while retry_count < self._retry:
                    try:
                        # Add a small delay for retries
                        time.sleep(1)
                        if self._download_file(
                            target_local_path, remote_path, check_for_existence,
                            target_remote_hash, target_remote_size
                        ):
                            self.downloaded_files.append(remote_path)
                            self._downloaded_files_paths.append(target_local_path)
                            self.corrupted_files = [
                                f for f in self.corrupted_files if f != remote_path
                            ]
                            break
                        retry_count += 1
                    except Exception as e:
                        self._logger.error(
                             f"Retry {retry_count} failed for {remote_path}: {e}"
                        )
                        retry_count += 1

        # Final summary logs
        self._log_summary()

    def count_existing_files(
            self,
            bucket_name: str,
            remote_prefix: str | None = None
    ) -> int:
        """
        Counts existing objects in the specified bucket under a given prefix.

        :param bucket_name: Name of the bucket.
        :param remote_prefix: Prefix to filter objects by.
        :return: Number of objects found.
        :raises S3Error: If there is an error fetching the files.
        """
        num_existing_objects = self._oshandler._count_existing_files(
            bucket_name=bucket_name, remote_prefix=remote_prefix
        )

        return num_existing_objects

    def delete(self) -> None:
        """
        Deletes local files after successful download.

        :return: None
        """
        self._filehandler._delete_files_safely(self._downloaded_files_paths, "downloaded file")
        self._filehandler._cleanup_empty_dirs(self.files_path)
