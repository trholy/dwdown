from dwdown.download import OSDownloader

# Initialize OSDownloader
minio_downloader = OSDownloader(
    endpoint="your-minio-sever.com",
    access_key="your-access-key",
    secret_key="your-secret-key",
    files_path="download_files",     # Local directory to save downloaded files
    bucket_name="weather-forecasts", # Source bucket
    secure=False,                    # True for HTTPS, False for HTTP
    log_files_path="log_files",
    n_jobs=4                         # Parallel download workers
)

# Download files — integrity is verified via S3-compatible ETag (size pre-check + composite hash)
minio_downloader.download(check_for_existence=True)

# Print status after download
# Note: OSDownloader has no separate failed_files list — all failures
# (network errors and integrity mismatches) are collected in corrupted_files.
print("Successfully downloaded files:", minio_downloader.downloaded_files)
print("Download might be corrupted:", minio_downloader.corrupted_files)

# Delete local files that were successfully downloaded
# minio_downloader.delete()
