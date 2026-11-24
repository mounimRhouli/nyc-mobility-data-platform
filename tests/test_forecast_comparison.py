from datetime import datetime, timedelta
import pytest
from src.analytics.compare_forecasts import compare_forecasts


def test_fixed_origin_comparison_uses_only_training_data():
    start = datetime(2025, 1, 1)
    observations = [(start + timedelta(hours=i), 10 if i < 168 else 15) for i in range(170)]
    seen = []
    def fake_model(train, horizon):
        seen.extend(train)
        return [14] * horizon
    result = compare_forecasts(observations, start + timedelta(hours=168), fake_model)
    assert len(seen) == 168 and set(seen) == {10}
    assert result['weekly_baseline_mae'] == 5
    assert result['sarima_mae'] == 1


def test_comparison_rejects_gaps():
    start = datetime(2025, 1, 1)
    with pytest.raises(ValueError, match='continuous'):
        compare_forecasts([(start, 1), (start + timedelta(hours=2), 2)], start)


def test_rolling_origins_only_train_on_previous_observations():
    from src.analytics.compare_forecasts import rolling_origin_backtest
    start = datetime(2025, 1, 1)
    observations = [(start + timedelta(hours=i), float(i)) for i in range(216)]
    lengths = []
    def fake_model(train, horizon):
        lengths.append(len(train))
        return [0] * horizon
    result = rolling_origin_backtest(observations, start + timedelta(hours=168),
                                     horizon=12, step=24, max_windows=2, fit_predict=fake_model)
    assert lengths == [168, 192]
    assert result['evaluated_windows'] == 2
