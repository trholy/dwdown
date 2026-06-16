from dwdown.download import ForecastDownloader

variables = [
    'aswdifd_s',
    'relhum',
    'smi',
]

for variable in variables:

    # Initialize ForecastDownloader
    dwd_downloader = ForecastDownloader(
        url=f"https://opendata.dwd.de/weather/nwp/icon-d2/grib/09/{variable}/",
        retry=0,
        delay=0.1,
        n_jobs=4,
        files_path=f"download_files/09/{variable}",
        log_files_path="log_files"
    )

    # Fetch download links
    # timesteps: explicit list of integer forecast hours to include; None = no filter
    dwd_downloader.get_links(
        exclude_pattern=["icosahedral"],
        timesteps=list(range(49)),  # hours 0–48
    )

    # Download files
    dwd_downloader.download(check_for_existence=True)

    # Print status after download
    print("Successfully downloaded files:", dwd_downloader.downloaded_files)
    print("Failed downloads:", dwd_downloader.failed_files)
    print("Download might be corrupted:", dwd_downloader.corrupted_files)
