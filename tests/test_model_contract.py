import pytest
from src.model_contract import validate_feature_contract


class Scaler:
    feature_names_in_ = ['fare', 'distance']


def test_feature_contract_accepts_matching_order():
    validate_feature_contract(Scaler(), ['fare', 'distance'])


def test_feature_contract_rejects_different_order():
    with pytest.raises(ValueError, match='feature contract'):
        validate_feature_contract(Scaler(), ['distance', 'fare'])


def test_feature_contract_rejects_unnamed_model():
    with pytest.raises(ValueError, match='feature contract'):
        validate_feature_contract(object(), ['fare'])
