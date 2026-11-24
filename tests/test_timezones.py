from datetime import datetime, timezone
import pytest
from src.analytics.timezones import local_hour_to_utc


def test_new_york_hour_converts_to_utc():
    assert local_hour_to_utc(2025, 1, 1, 9) == datetime(2025, 1, 1, 14, tzinfo=timezone.utc)


def test_ambiguous_and_nonexistent_hours_are_rejected():
    with pytest.raises(ValueError, match='ambiguous or nonexistent'):
        local_hour_to_utc(2025, 11, 2, 1)
    with pytest.raises(ValueError, match='ambiguous or nonexistent'):
        local_hour_to_utc(2025, 3, 9, 2)
