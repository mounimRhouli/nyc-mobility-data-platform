from datetime import datetime, timezone
import pytest
from src.pipeline.daemon import schedule_due


def test_scheduler_runs_after_configured_utc_time():
    assert not schedule_due(datetime(2026, 1, 15, 3, tzinfo=timezone.utc), 15, 4)
    assert schedule_due(datetime(2026, 1, 15, 4, tzinfo=timezone.utc), 15, 4)
    assert schedule_due(datetime(2026, 1, 16, 0, tzinfo=timezone.utc), 15, 4)


def test_scheduler_rejects_invalid_day():
    with pytest.raises(ValueError):
        schedule_due(datetime.now(timezone.utc), 29, 4)
