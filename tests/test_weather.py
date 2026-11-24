import pytest
from src.analytics.weather import join_hourly


def test_join_uses_utc_and_preserves_missing_weather():
    demand = [{'timestamp': '2025-01-01T09:00:00-05:00', 'trips': '10'},
              {'timestamp': '2025-01-01T15:00:00Z', 'trips': '12'}]
    weather = [{'timestamp': '2025-01-01T14:00:00Z', 'precipitation_mm': '2'}]
    result = join_hourly(demand, weather)
    assert result[0]['precipitation_present'] is True
    assert result[1]['precipitation_present'] is None


def test_duplicate_or_naive_observations_are_rejected():
    row = {'timestamp': '2025-01-01T14:00:00Z', 'precipitation_mm': '1'}
    with pytest.raises(ValueError, match='duplicate weather'):
        join_hourly([], [row, row])
    with pytest.raises(ValueError, match='timezone'):
        join_hourly([{'timestamp': '2025-01-01T14:00:00', 'trips': '1'}], [])
