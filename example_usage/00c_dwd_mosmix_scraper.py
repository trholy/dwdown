from dwdown.download import MOSMIXDownloader

# Initialize MOSMIXDownloader
# mosmix_type can be "MOSMIX_L" (single-station files) or "MOSMIX_S" (all-stations files)
scraper = MOSMIXDownloader(
    mosmix_type="MOSMIX_L",
    base_url=None,             # Base URL constructed automatically based on mosmix_type
    files_path=None,           # Path for downloaded files (defaults to download_files)
    extracted_files_path=None, # Path for extracted files (defaults to extracted_files)
    log_files_path="log_files",
    delay=1,
    retry=0,
    timeout=30
)

# Get download links for a specific station.
# For MOSMIX_L, station_ids selects individual station files.
# To pin a specific forecast run, pass a YYYYMMDDhh token via include_pattern —
# e.g. include_pattern=["2026061109"] matches MOSMIX_L_2026061109_01001.kmz
# (single-station) and MOSMIX_L_2026061109.kmz (all-stations) alike.
# Omit include_pattern to download the latest available run.
links = scraper.get_links(
    station_ids=['01001'],  # Jan Mayen — only relevant for MOSMIX_L
)
print(f"Found {len(links)} links:", links)

# Download files — post-download size is verified against DWD-reported size
scraper.download(check_for_existence=True)

# Print status after download
print("Successfully downloaded files:", scraper.downloaded_files)
print("Failed downloads:", scraper.failed_files)
print("Download might be corrupted:", scraper.corrupted_files)

# Unpack KMZ files to KML
scraper.extract(check_for_existence=True)

# Read KML data into DataFrames
data = scraper.read_data(save_as_parquet=True)

if data:
    for filename, df in data.items():
        print(f"Processed {filename}:")
        print(df.head())
else:
    print("No data processed.")
