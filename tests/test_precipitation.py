import pytest
from src.analytics.precipitation import compare_precipitation


def test_comparison_matches_weekday_and_local_hour():
    rows = [
        {'timestamp': '2025-01-06T14:00:00Z', 'trips': '12', 'precipitation_present': 'True'},
        {'timestamp': '2025-01-13T14:00:00Z', 'trips': '8', 'precipitation_present': 'False'},
        {'timestamp': '2025-01-07T14:00:00Z', 'trips': '99', 'precipitation_present': 'True'},
        {'timestamp': '2025-01-20T14:00:00Z', 'trips': '10', 'precipitation_present': ''},
    ]
    result = compare_precipitation(rows)
    assert result['matched_weekday_hour_groups'] == 1
    assert result['mean_within_group_difference'] == 4
    assert result['missing_weather_hours'] == 1


def test_comparison_rejects_invalid_flags():
    with pytest.raises(ValueError, match='precipitation_present'):
        compare_precipitation([{'precipitation_present': 'maybe'}])
