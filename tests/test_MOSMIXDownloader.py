from unittest.mock import patch

import polars as pl
import pytest
import requests
import responses

from dwdown.download import MOSMIXDownloader
from dwdown.utils.file_handling import FileHandler

TEST_URL_BASE = "https://opendata.dwd.de/weather/local_forecasts/mos/"

@pytest.fixture
def mock_handlers():
    """Mock the handlers used by MOSMIX_Downloader."""
    with patch("dwdown.download.mosmix_download.SessionHandler") as MockSessionHandler, \
         patch("dwdown.download.mosmix_download.LogHandler") as MockLogHandler, \
         patch("dwdown.download.mosmix_download.FileHandler") as MockFileHandler, \
         patch("dwdown.download.mosmix_download.TimeHandler") as MockTimeHandler:
        
        # Setup SessionHandler to return a REAL session so 'responses' works
        session_instance = MockSessionHandler.return_value
        session_instance._session = requests.Session()
        session_instance.get_session.return_value = session_instance._session
        
        yield {
            "session": MockSessionHandler,
            "log": MockLogHandler,
            "file": MockFileHandler,
            "time": MockTimeHandler
        }

@pytest.fixture
def downloader(tmp_path, mock_handlers):
    """
    Creates a MOSMIXDownloader instance with temporary paths.
    """
    downloads_dir = tmp_path / "downloads"
    extracted_dir = tmp_path / "extracted"
    logs_dir = tmp_path / "logs"
    
    downloads_dir.mkdir()
    extracted_dir.mkdir()
    logs_dir.mkdir()

    return MOSMIXDownloader(
        mosmix_type="MOSMIX_L",
        files_path=str(downloads_dir),
        extracted_files_path=str(extracted_dir),
        log_files_path=str(logs_dir),
        delay=0,
        retry=0
    )

@responses.activate
def test_get_links_mosmix_l_single_station(downloader):
    # Test for MOSMIX_L single station URL construction
    station_id = "01001"
    station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{station_id}/kml/"
    
    sample_html = f'''
    <html><body><pre>
    <a href="MOSMIX_L_2026013015_{station_id}.kmz">file1.kmz</a>
    <a href="MOSMIX_L_2026013021_{station_id}.kmz">file2.kmz</a>
    </pre></body></html>
    '''
    responses.add(responses.GET, station_url, body=sample_html, status=200)
    
    # Mock filtering to return everything
    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames
    
    links = downloader.get_links(station_ids=[station_id])
    
    assert len(links) == 2
    assert f"{station_url}MOSMIX_L_2026013015_{station_id}.kmz" in links

@responses.activate
def test_get_links_mosmix_s_all_stations(tmp_path, mock_handlers):
    # Test for MOSMIX_S (all stations)
    downloader = MOSMIXDownloader(
        mosmix_type="MOSMIX_S",
        files_path=str(tmp_path/"downloads"),
        extracted_files_path=str(tmp_path/"extracted"),
        log_files_path=str(tmp_path/"logs"),
        delay=0
    )
    
    all_stations_url = f"{TEST_URL_BASE}MOSMIX_S/all_stations/kml/"
    
    sample_html = '''
    <html><body><pre>
    <a href="MOSMIX_S_LATEST_240.kmz">latest.kmz</a>
    </pre></body></html>
    '''
    responses.add(responses.GET, all_stations_url, body=sample_html, status=200)
    
    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames
    
    links = downloader.get_links()
    
    assert len(links) == 1
    assert f"{all_stations_url}MOSMIX_S_LATEST_240.kmz" in links

@responses.activate
def test_get_links_mosmix_l_populates_remote_file_sizes(downloader):
    station_id = "01001"
    station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{station_id}/kml/"
    filename = f"MOSMIX_L_2026013015_{station_id}.kmz"

    sample_html = (
        "<html><body><pre>"
        f'<a href="{filename}">{filename}</a>          15-Jun-2026 00:43:46              670576\n'
        "</pre></body></html>"
    )
    responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames
    downloader._filehandler._parse_remote_file_sizes.side_effect = FileHandler._parse_remote_file_sizes

    downloader.get_links(station_ids=[station_id])

    assert downloader.remote_file_sizes == {filename: 670576}


@responses.activate
def test_get_links_mosmix_l_merges_remote_file_sizes_across_stations(downloader):
    station_ids = ["01001", "01002"]
    filenames = {}

    for station_id in station_ids:
        station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{station_id}/kml/"
        filename = f"MOSMIX_L_2026013015_{station_id}.kmz"
        filenames[station_id] = filename
        size = 670576 if station_id == "01001" else 123456

        sample_html = (
            "<html><body><pre>"
            f'<a href="{filename}">{filename}</a>          15-Jun-2026 00:43:46              {size}\n'
            "</pre></body></html>"
        )
        responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames
    downloader._filehandler._parse_remote_file_sizes.side_effect = FileHandler._parse_remote_file_sizes

    downloader.get_links(station_ids=station_ids)

    assert downloader.remote_file_sizes == {
        filenames["01001"]: 670576,
        filenames["01002"]: 123456,
    }


@responses.activate
def test_get_links_alphanumeric_station_id_not_padded(downloader):
    # Alphanumeric MOSMIX_L station IDs must not get a spurious leading zero.
    station_id = "M552"
    station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{station_id}/kml/"

    sample_html = f'''
    <html><body><pre>
    <a href="MOSMIX_L_2026013015_{station_id}.kmz">file1.kmz</a>
    </pre></body></html>
    '''
    responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames

    links = downloader.get_links(station_ids=[station_id])

    assert len(links) == 1
    assert f"{station_url}MOSMIX_L_2026013015_{station_id}.kmz" in links


@responses.activate
def test_get_links_numeric_short_id_still_padded(downloader):
    # Short numeric station IDs are still zero-padded to width 5.
    station_id = "1766"
    padded_id = "01766"
    station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{padded_id}/kml/"

    sample_html = f'''
    <html><body><pre>
    <a href="MOSMIX_L_2026013015_{padded_id}.kmz">file1.kmz</a>
    </pre></body></html>
    '''
    responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames

    links = downloader.get_links(station_ids=[station_id])

    assert len(links) == 1
    assert f"{station_url}MOSMIX_L_2026013015_{padded_id}.kmz" in links


@responses.activate
def test_get_links_five_char_ids_unchanged(downloader):
    # 5-char IDs (numeric or alphanumeric) pass through unchanged.
    for station_id in ["10384", "P0299"]:
        station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{station_id}/kml/"
        sample_html = f'''
        <html><body><pre>
        <a href="MOSMIX_L_2026013015_{station_id}.kmz">file1.kmz</a>
        </pre></body></html>
        '''
        responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames

    links = downloader.get_links(station_ids=["10384", "P0299"])

    assert len(links) == 2
    assert any("10384" in link for link in links)
    assert any("P0299" in link for link in links)


@responses.activate
def test_get_links_mixed_alphanumeric_and_numeric_batch(downloader):
    # Regression guard: one alphanumeric + one numeric ID in the same call.
    station_ids = ["M552", "10384"]

    for padded_id in station_ids:
        station_url = f"{TEST_URL_BASE}MOSMIX_L/single_stations/{padded_id}/kml/"
        sample_html = f'''
        <html><body><pre>
        <a href="MOSMIX_L_2026013015_{padded_id}.kmz">file1.kmz</a>
        </pre></body></html>
        '''
        responses.add(responses.GET, station_url, body=sample_html, status=200)

    downloader._filehandler._simple_filename_filter.side_effect = lambda filenames, **kwargs: filenames

    links = downloader.get_links(station_ids=station_ids)

    assert len(links) == 2
    assert any("M552" in link for link in links)
    assert any("10384" in link for link in links)


def test_download_file_size_mismatch_marks_corrupted(downloader, tmp_path):
    mock_link = "http://example.com/data.kmz"
    downloader.download_links = [mock_link]
    downloader.remote_file_sizes = {"data.kmz": 999}
    downloader._filehandler._verify_file_size.side_effect = FileHandler._verify_file_size

    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, mock_link, body=b"KMZDATA", status=200)

        downloader.download()

    assert mock_link in downloader.failed_files
    assert mock_link in downloader.corrupted_files
    assert mock_link not in downloader.downloaded_files


def test_download_corruption_recovers_on_retry(downloader, tmp_path):
    mock_link = "http://example.com/data.kmz"
    downloader.download_links = [mock_link]
    downloader._retry = 1
    downloader.remote_file_sizes = {"data.kmz": 7}
    downloader._filehandler._verify_file_size.side_effect = FileHandler._verify_file_size

    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, mock_link, body=b"BAD", status=200)
        rsps.add(responses.GET, mock_link, body=b"KMZDATA", status=200)

        downloader.download()

    assert mock_link in downloader.downloaded_files
    assert mock_link not in downloader.failed_files
    assert mock_link not in downloader.corrupted_files


def test_download_existence_check_redownloads_on_size_mismatch(downloader, tmp_path):
    mock_link = "http://example.com/data.kmz"
    downloader.download_links = [mock_link]
    downloader.remote_file_sizes = {"data.kmz": 7}
    downloader._filehandler._verify_file_size.side_effect = FileHandler._verify_file_size

    existing_file = tmp_path / "downloads" / "data.kmz"
    existing_file.write_bytes(b"BAD")

    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, mock_link, body=b"KMZDATA", status=200)

        downloader.download(check_for_existence=True)

    assert mock_link in downloader.downloaded_files
    assert existing_file.read_bytes() == b"KMZDATA"


def test_parse_kml_simple(downloader, tmp_path):
    # Create a dummy KML file
    kml_content = """<?xml version="1.0" encoding="ISO-8859-1"?>
<kml xmlns:kml="http://www.opengis.net/kml/2.2">
  <Document>
    <dwd:ForecastTimeSteps xmlns:dwd="https://opendata.dwd.de/weather/lib/pointforecast_dwd_extension_V1_0.xsd">
      <dwd:TimeStep>2023-01-01T00:00:00.000Z</dwd:TimeStep>
      <dwd:TimeStep>2023-01-01T01:00:00.000Z</dwd:TimeStep>
    </dwd:ForecastTimeSteps>
    <kml:Placemark>
      <kml:name>01001</kml:name>
      <kml:description>STATION DESCRIPTION</kml:description>
      <kml:ExtendedData>
        <dwd:Forecast xmlns:dwd="https://opendata.dwd.de/weather/lib/pointforecast_dwd_extension_V1_0.xsd" dwd:elementName="TTT">
          <dwd:value> 273.15 274.15 </dwd:value>
        </dwd:Forecast>
      </kml:ExtendedData>
    </kml:Placemark>
  </Document>
</kml>
"""
    kml_file = tmp_path / "extracted" / "test.kml"
    (tmp_path / "extracted").mkdir(exist_ok=True)
    kml_file.write_text(kml_content)
    
    # Use private method to test parsing logic directly
    df = downloader._parse_kml(str(kml_file))

    assert df is not None
    assert len(df) > 0
    # Check Station, Time columns
    assert "01001" in df["Station"].to_list()
    assert "2023-01-01T00:00:00.000Z" in df["Time"].to_list()
    # Check Columns
    assert "TTT" in df.columns
    # Check Value
    row = df.filter(
        (pl.col("Station") == "01001") &
        (pl.col("Time") == "2023-01-01T00:00:00.000Z")
    )
    val = row["TTT"][0]
    assert val == 273.15
