from src.dashboard.demand import demand_pipeline


def test_empty_filters_do_not_request_all_records():
    assert demand_pipeline(2025, [], ['Manhattan']) == []
    assert demand_pipeline(2025, ['yellow'], []) == []


def test_query_filters_before_aggregation():
    query = demand_pipeline(2025, ['yellow'], ['Manhattan'])
    assert query[0]['$match'] == {'year': 2025, 'vehicle_type': {'$in': ['yellow']},
                                  'borough': {'$in': ['Manhattan']}}
    assert query[1]['$group']['trips'] == {'$sum': '$total_trips'}


def test_demand_aggregation_against_mongodb():
    import os
    import uuid
    import pytest
    if os.getenv('RUN_MONGO_INTEGRATION') != '1':
        pytest.skip('opt-in MongoDB integration test')
    from pymongo import MongoClient
    client = MongoClient(os.getenv('TEST_MONGO_URI', 'mongodb://admin:password123@localhost:27020/?authSource=admin'),
                         serverSelectionTimeoutMS=5000)
    collection = client['tlc_integration_test']['demand_' + uuid.uuid4().hex]
    try:
        collection.insert_many([
            {'year': 2025, 'month': 1, 'hour': 9, 'borough': 'Manhattan', 'vehicle_type': 'yellow', 'total_trips': 7},
            {'year': 2025, 'month': 1, 'hour': 9, 'borough': 'Manhattan', 'vehicle_type': 'yellow', 'total_trips': 3},
            {'year': 2025, 'month': 1, 'hour': 9, 'borough': 'Queens', 'vehicle_type': 'yellow', 'total_trips': 20},
        ])
        assert list(collection.aggregate(demand_pipeline(2025, ['yellow'], ['Manhattan']))) == [
            {'month': 1, 'hour': 9, 'borough': 'Manhattan', 'trips': 10}]
    finally:
        collection.drop()
        client.close()


def test_zone_query_aggregates_counts_by_pickup_zone():
    from src.dashboard.demand import zone_demand_pipeline
    pipeline = zone_demand_pipeline(2025, ['yellow'], ['Manhattan'])
    assert pipeline[0]['$match']['pickup_zone_id'] == {'$ne': None}
    assert pipeline[1]['$group']['_id'] == '$pickup_zone_id'


def test_period_comparison_handles_zero_baseline():
    from src.dashboard.demand import compare_totals
    assert compare_totals(100, 125) == {'difference': 25, 'relative_change': 0.25}
    assert compare_totals(0, 5) == {'difference': 5, 'relative_change': None}
