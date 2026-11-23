from datetime import datetime, timedelta
import pytest
from src.analytics.forecast import weekly_naive_backtest


def test_backtest_uses_same_hour_previous_week_and_reports_error():
    start = datetime(2025, 1, 8, 9)
    observations = [(start - timedelta(days=7), 10), (start, 14),
                    (start + timedelta(hours=1), 5)]
    result = weekly_naive_backtest(observations, start)
    assert result['observations'] == 2
    assert result['predictions'] == 1
    assert result['coverage'] == 0.5
    assert result['mae'] == 4


def test_backtest_rejects_duplicate_hours():
    ts = datetime(2025, 1, 1)
    with pytest.raises(ValueError, match='duplicate'):
        weekly_naive_backtest([(ts, 2), (ts, 3)], ts)


def test_backtest_returns_no_score_without_prior_week():
    ts = datetime(2025, 1, 1)
    result = weekly_naive_backtest([(ts, 3)], ts)
    assert result['mae'] is None
    assert result['coverage'] == 0
