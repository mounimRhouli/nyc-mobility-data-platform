import pandas as pd
import pytest
from src.dashboard.forecast import parse_hourly_frame


def test_forecast_input_is_sorted_and_utc():
    frame = pd.DataFrame({'timestamp': ['2025-01-01T02:00:00Z', '2025-01-01T01:00:00Z'],
                          'trips': [2, 1]})
    observations = parse_hourly_frame(frame)
    assert observations[0][1] == 1
    assert observations[0][0].utcoffset().total_seconds() == 0


def test_forecast_input_requires_expected_columns():
    with pytest.raises(ValueError, match='timestamp and trips'):
        parse_hourly_frame(pd.DataFrame({'value': [1]}))
