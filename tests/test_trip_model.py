import pandas as pd
import pytest
from src.analytics.train_trip_anomaly import train_trip_model
from src.model_contract import TRIP_FEATURES, validate_feature_contract


def example_frame():
    data = {'timestamp': ['2025-01-01T00:00:00Z', '2025-01-02T00:00:00Z', '2025-02-01T00:00:00Z']}
    for name in TRIP_FEATURES:
        data[name] = [1., 2., 3.]
    return pd.DataFrame(data)


def test_training_produces_compatible_scaler_and_holdout_metrics():
    model, scaler, metrics = train_trip_model(example_frame(), '2025-02-01T00:00:00Z')
    validate_feature_contract(scaler, TRIP_FEATURES)
    assert model.n_features_in_ == len(TRIP_FEATURES)
    assert metrics['train_rows'] == 2
    assert metrics['holdout_rows'] == 1


def test_training_rejects_empty_holdout():
    with pytest.raises(ValueError, match='holdout'):
        train_trip_model(example_frame(), '2026-01-01T00:00:00Z')
