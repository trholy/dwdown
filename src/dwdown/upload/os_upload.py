import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from dwdown.utils.date_time_utilis import DateHandler, TimeHandler
from dwdown.utils.file_handling import FileHandler
from dwdown.utils.general_utilis import Utilities
from dwdown.utils.log_handling import LogHandler
from dwdown.utils.network_handling import ClientHandler
from dwdown.utils.os_handling import OSHandler


class OSUploader:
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
        Initializes the OSUploader with necessary parameters.

        :param endpoint: The endpoint of the storage service.
        :param access_key: The access key for authentication.
        :param secret_key: The secret key for authentication.
        :param secure: Whether to use secure connection.
        :param files_path: The local path to the files to be uploaded.
        :param bucket_name: The name of the bucket to upload files to.
        :param log_files_path: The path to store log files.
        :param delay: Optional delay between downloads (in seconds).
        :param n_jobs: Number of parallel jobs for uploading.
        :param retry: Number of retries for failed uploads.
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

        self.uploaded_files = []
        self.corrupted_files = []

    def _build_upload_list(
            self,
            local_files_with_hashes: dict[str, str],
            remote_prefix: str,
            existing_remote_files_with_hashes: dict[str, tuple[str, int]] | None = None
    ):
        """
        Builds a list of files to upload.

        :param local_files_with_hashes: Dictionary of local filenames and their S3 ETags.
        :param remote_prefix: Prefix for the remote path.
        :param existing_remote_files_with_hashes: Dictionary mapping remote basenames
            to ``(etag, size)`` tuples.
        :return: List of tuples containing local and remote file paths.
        """
        files_to_upload = []
        for local_path, local_etag in local_files_with_hashes.items():
            local_file_path = os.path.normpath(local_path)
            basename = os.path.basename(local_file_path)

            # Skip if file already present in remote with matching ETag and size
            if basename in existing_remote_files_with_hashes:
                remote_etag, remote_size = existing_remote_files_with_hashes[basename]
                local_size = os.path.getsize(local_file_path)
                if local_size == remote_size and local_etag == remote_etag:
                    self._logger.info(f"Skipping already uploaded file: {basename}")
                    continue

            relative_path = os.path.relpath(local_file_path, self.files_path)
            remote_path = f"{remote_prefix.rstrip('/')}/{relative_path.replace(os.sep, '/')}"
            files_to_upload.append((local_file_path, remote_path, local_etag))

        return files_to_upload

    def _upload_file(
            self,
            local_file_path: str,
            remote_path: str,
            local_md5: str
    ) -> bool:
        """
        Uploads a single file and checks for integrity.

        :param local_file_path: The path to the local file.
        :param remote_path: The path to the remote file.
        :param local_md5: The MD5 hash of the local file.
        :return: True if the file was uploaded successfully, False otherwise.
        """
        try:
            # Respect the delay between uploads
            if self._delay > 0:
                time.sleep(self._delay)

            self._client.fput_object(
                self.bucket_name, remote_path, local_file_path,
                part_size=self._oshandler.PART_SIZE,
            )

            obj_stat = self._client.stat_object(self.bucket_name, remote_path)
            if self._oshandler._verify_file_integrity(
                local_file_path,
                remote_hash=obj_stat.etag,
                remote_size=obj_stat.size,
            ):
                self._logger.info(f"Successfully uploaded: {local_file_path}")
                return True
            else:
                self._logger.warning(
                    f"Hash mismatch: {local_file_path} (possible corruption)."
                )
                self.corrupted_files.append(local_file_path)
                return False

        except Exception as e:
            self._logger.error(f"Failed to upload {local_file_path}: {e}")
            self.corrupted_files.append(local_file_path)
            return False

    def _log_summary(self) -> None:
        """
        Logs the summary of the upload process.
        """
        self._logger.info(f"Uploaded {len(self.uploaded_files)} files successfully.")
        if self.corrupted_files:
            self._logger.warning(f"{len(self.corrupted_files)} files may be corrupted.")

        self._loghandler._write_log_file(self.uploaded_files, "uploaded_files")
        self._loghandler._write_log_file(self.corrupted_files, "corrupted_files")

    def upload(
            self,
            check_for_existence: bool = False,
            prefix: str | None = None,
            suffix: str | None = None,
            include_pattern: list[str] | None = None,
            exclude_pattern: list[str] | None = None,
            additional_patterns: dict | None = None,
            skip_time_step_filtering_variables: list[str] | None = None,
            variables: list[str] | None = None,
            timesteps: list[int] | None = None,
            remote_prefix: str = ""
    ) -> None:
        """
        Uploads files from the local path to the specified bucket.

        :param check_for_existence: If True, checks if the file already exists
         in the remote bucket and skips the upload if ETag and size match.
        :param prefix: Prefix for the folder in the bucket.
        :param suffix: The file extension to filter by.
        :param timesteps: Explicit list of integer timesteps to include (e.g.
         ``[0, 1, 2, ..., 78, 81, 84, ..., 180]``). Pass None to skip
         timestep filtering entirely.
        :param include_pattern: List of patterns to include.
        :param exclude_pattern: List of patterns to exclude.
        :param additional_patterns: Additional patterns for filtering.
        :param skip_time_step_filtering_variables: Variables to skip timestep filtering.
        :param variables: List of variables to filter by.
        :param remote_prefix: Prefix for the folder in the bucket.
        """
        self._oshandler._ensure_bucket(self.bucket_name, True)
        if check_for_existence:
            existing_remote_files_with_hashes = self._oshandler._fetch_existing_files(
                self.bucket_name, remote_prefix, True
            )
        else:
            existing_remote_files_with_hashes = {}

        filenames = self._filehandler._search_directory(self.files_path)
        filenames = self._utilities._flatten_list(filenames)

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

        filtered_filenames = self._filehandler._advanced_filename_filter(
            filenames=filtered_filenames,
            patterns=additional_patterns,
            variables=variables
        )

        local_files_with_hashes = {}
        for obj in filtered_filenames:
            local_files_with_hashes[obj] = self._oshandler._compute_s3_etag(
                obj, self._oshandler.PART_SIZE
            )

        files_to_upload = self._build_upload_list(
            local_files_with_hashes,
            remote_prefix,
            existing_remote_files_with_hashes
        )

        # Step 3: Parallel Upload with Real-time Logging
        # Keep track of all potential uploads to map back for retries
        # dict[local_file_path, (remote_path, local_md5)]
        upload_map = {local: (remote, md5) for local, remote, md5 in files_to_upload}

        with ThreadPoolExecutor(max_workers=self._n_jobs) as executor:
            futures = {
                executor.submit(
                    self._upload_file, local, remote, local_md5): local
                for local, remote, local_md5 in files_to_upload
            }

            for future in as_completed(futures):
                local_file_path = futures[future]
                try:
                    if future.result():
                        self.uploaded_files.append(local_file_path)
                    else:
                        # Added to corrupted_files inside _upload_file, but we verify here
                        if local_file_path not in self.corrupted_files:
                             self.corrupted_files.append(local_file_path)
                except Exception as e:
                    self._logger.error(
                        f"Error uploading {local_file_path}: {e}"
                    )
                    if local_file_path not in self.corrupted_files:
                        self.corrupted_files.append(local_file_path)

        # Step 4: Retry Failed Uploads
        if self._retry > 0 and self.corrupted_files:
            self._logger.warning(
                f"Retrying {len(self.corrupted_files)}"
                f" failed uploads up to {self._retry} times..."
            )

            # Create a copy to iterate safely
            for local_file_path in list(self.corrupted_files):
                if local_file_path not in upload_map:
                    continue
                
                remote_path, local_md5 = upload_map[local_file_path]
                retry_count = 0
                
                while retry_count < self._retry:
                    try:
                        # Add a small delay for retries
                        time.sleep(1) 
                        if self._upload_file(local_file_path, remote_path, local_md5):
                            self.uploaded_files.append(local_file_path)
                            self.corrupted_files = [
                                f for f in self.corrupted_files if f != local_file_path
                            ]
                            break
                        retry_count += 1
                    except Exception as e:
                        self._logger.error(
                             f"Retry {retry_count} failed for {local_file_path}: {e}"
                        )
                        retry_count += 1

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
        Deletes local files after successful upload.

        :return: None
        """
        self._filehandler._delete_files_safely(self.uploaded_files, "uploaded file")
        self._filehandler._cleanup_empty_dirs(self.files_path)
