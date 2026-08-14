from dwdown.upload import OSUploader

# Initialize OSUploader
uploader = OSUploader(
    endpoint="your-minio-sever.com",
    access_key="your-access-key",
    secret_key="your-secret-key",
    files_path="download_files",     # Local directory containing files to upload
    bucket_name="weather-forecasts", # Target bucket
    secure=False,                    # True for HTTPS, False for HTTP
    log_files_path="log_files",
    n_jobs=4                         # Parallel upload workers
)

# Upload files — integrity is verified via S3-compatible ETag (size pre-check + composite hash)
uploader.upload()

# Delete local files that were successfully uploaded
uploader.delete()

# Print status after upload
print("Successfully uploaded files:", uploader.uploaded_files)
print("Upload might be corrupted:", uploader.corrupted_files)
