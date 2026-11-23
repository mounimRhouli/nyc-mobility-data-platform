"""Behavioral checks for retry-safe replacement of Gold aggregates."""
import pytest
from pymongo.errors import BulkWriteError
from src.stream_marts import upsert_demand, upsert_financials


class Result:
    upserted_count = 0
    modified_count = 1


class Collection:
    def __init__(self):
        self.documents = {}
        self.fail = False

    def bulk_write(self, operations, ordered=False):
        if self.fail:
            raise BulkWriteError({'writeErrors': [{'errmsg': 'test failure'}], 'nInserted': 0})
        for operation in operations:
            key = tuple(sorted(operation._filter.items()))
            doc = self.documents.setdefault(key, dict(operation._filter))
            for field, value in operation._doc.get('$inc', {}).items():
                doc[field] = doc.get(field, 0) + value
            doc.update(operation._doc.get('$set', {}))
        return Result()


class DB(dict):
    def __missing__(self, key):
        self[key] = Collection()
        return self[key]


def row():
    return {'vehicle_type': 'yellow', 'year': 2026, 'month': 1, 'day': 1,
            'hour': 9, 'pickup_zone_id': 1, 'zone_name': 'A', 'borough': 'B',
            'total_trips': 2, 'total_passengers': 3, 'avg_duration_min': 4.0,
            'total_revenue': 10., 'avg_revenue_per_trip': 5., 'total_tips': 2.,
            'avg_tip': 1., 'total_tolls': 1.}


def test_repeated_snapshot_does_not_increase_totals():
    db = DB()
    for _ in range(2):
        upsert_demand(db, [row()], 2026)
        upsert_financials(db, [row()], 2026)
    demand = next(iter(db['stream_mart_demand'].documents.values()))
    financials = next(iter(db['stream_mart_financials'].documents.values()))
    assert demand['total_trips'] == 2
    assert demand['total_passengers'] == 3
    assert financials['total_trips'] == 2
    assert financials['total_revenue'] == 10.


def test_failed_write_is_not_reported_as_success():
    db = DB()
    db['stream_mart_demand'].fail = True
    with pytest.raises(RuntimeError, match='Demand mart write failed'):
        upsert_demand(db, [row()], 2026)
