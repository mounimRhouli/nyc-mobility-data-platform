"""Validation of feature contracts for inference."""


def validate_feature_contract(scaler, expected):
    """Reject unnamed, missing, reordered, or incompatible training features."""
    trained = getattr(scaler, 'feature_names_in_', None)
    if trained is None or list(trained) != list(expected):
        raise ValueError(f'Model feature contract does not match expected features: {list(expected)}')
