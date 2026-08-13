from dwdown.download import HistoricalDownloader


# Initialize HistoricalDownloader
scraper = HistoricalDownloader(
    base_url=None,                       # Base URL for historical data (defaults to DWD open data)
    files_path=None,                     # Path for downloaded files (defaults to download_files)
    extracted_files_path=None,           # Path for extracted files (defaults to extracted_files)
    log_files_path="log_files",          # Path for log files
    encoding=None,                       # Encoding for station description files (defaults to windows-1252)
    station_description_file_name=None,  # Station description filename (uses DWD default)
    delay=1,                             # 1 second delay between downloads
    retry=0,                             # Don't retry failed downloads
    timeout=30                           # 30 second timeout for requests
)

# Download station descriptions
scraper.download_station_description()

# Read station descriptions
station_descriptions = scraper.read_station_description()
print(station_descriptions)

# Get download links for specific stations
links = scraper.get_links(
    station_ids=['00001', '00003'],  # Zero-padded 5-digit station IDs
    prefix="tageswerte_KL",         # File prefix for daily weather data
    suffix="_hist.zip"              # File suffix for historical zip files
)
print(links)

# Download files — post-download size is verified against DWD-reported size
scraper.download(check_for_existence=True)

# Print status after download
print("Successfully downloaded files:", scraper.downloaded_files)
print("Failed downloads:", scraper.failed_files)
print("Download might be corrupted:", scraper.corrupted_files)

# Unpack ZIP files
scraper.extract(unpack_hist_data_only=True, check_for_existence=True)

# Read and save data as CSV
df = scraper.read_data(save_as_parquet=True)
print(df)
