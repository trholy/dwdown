from dwdown.processing import DataMerger, GribFileManager


# Initialize GribFileManager
processor = GribFileManager(
    files_path="download_files",          # Directory containing .bz2/.grib2 files
    extracted_files_path="extracted_files",
    converted_files_path="parquet_files",
)

# Retrieve downloaded filenames
file_names = processor.get_filenames()

# Decompress BZ2, convert GRIB2 to Parquet, and optionally apply a geographic bounding box
processor.get_parquet(
    file_names=file_names,
    apply_geo_filtering=True,
    start_lat=50.840,
    end_lat=51.000,
    start_lon=11.470,
    end_lon=11.690,
)


# Variables to build merged dataframe from
variables = [
    'aswdifd_s',
    'relhum',
    'smi',
]

# Per-variable level filter: only keep files whose level is in the given set
additional_patterns = {
    "relhum": [200, 975, 1000],
    "smi": [0, 9, 27],
}

# Initialize DataMerger
data_editor = DataMerger(
    files_path='parquet_files/09/',
    required_columns={'latitude', 'longitude', 'valid_time'},
    join_method='outer',
    additional_patterns=additional_patterns,
)

df = data_editor.merge(
    time_step=list(range(1)),
    variables=variables
)
print("Processed DataFrame:", df)

df.write_parquet('processed_dataframe.parquet')
