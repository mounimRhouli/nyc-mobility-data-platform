import pytest
from src.analytics.reconciliation import compare_counts


def row(trips, zone=1):
    return {'vehicle_type': 'yellow', 'year': 2025, 'month': 1, 'day': 3,
            'hour': 9, 'pickup_zone_id': zone, 'total_trips': trips}


def test_reconciliation_compares_summed_groups_and_missing_keys():
    differences = compare_counts([row(4), row(3), row(5, 2)], [row(7), row(2, 3)])
    assert {r['pickup_zone_id']: r['difference'] for r in differences} == {2: -5, 3: 2}


def test_reconciliation_rejects_bad_counts():
    with pytest.raises(ValueError):
        compare_counts([row(-1)], [])
