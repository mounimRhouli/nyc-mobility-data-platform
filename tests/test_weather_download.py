from datetime import date
import pytest
from src.analytics.download_weather import weather_rows


def test_api_precipitation_is_shifted_to_interval_start():
    payload = {'utc_offset_seconds': 0, 'hourly': {'time': ['2025-01-01T01:00', '2025-01-01T02:00'],
                                                  'precipitation': [1.5, None]}}
    rows = weather_rows(payload, date(2025, 1, 1), date(2025, 1, 1))
    assert rows == [{'timestamp': '2025-01-01T00:00:00+00:00', 'precipitation_mm': 1.5}]


def test_weather_rejects_wrong_timezone_and_missing_data():
    with pytest.raises(ValueError, match='UTC'):
        weather_rows({'utc_offset_seconds': 3600}, date(2025, 1, 1), date(2025, 1, 1))
