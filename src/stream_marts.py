"""Replace streaming mart aggregates from a complete Silver snapshot."""
import datetime
from pymongo import UpdateOne
from pymongo.errors import BulkWriteError

def upsert_demand(db, rows, stream_year):
    """
    Upsert demand KPIs into stream_mart_demand.
    Replaces totals computed from the current Silver snapshot.
    Key: (vehicle_type, year, month, day, hour, pickup_zone_id)
    """
    if not rows:
        return 0
    ops = []
    for r in rows:
        key = {
            'vehicle_type':   r['vehicle_type'],
            'year':           r['year'],
            'month':          r['month'],
            'day':            r['day'],
            'hour':           r['hour'],
            'pickup_zone_id': r.get('pickup_zone_id'),
        }
        ops.append(UpdateOne(
            filter=key,
            update={
                '$set': {
                    'total_trips':      r['total_trips'],
                    'total_passengers': r['total_passengers'],
                    'zone_name': r.get('zone_name'),
                    'borough': r.get('borough'),
                    'avg_duration_min': r['avg_duration_min'],
                    'updated_at':       datetime.datetime.utcnow(),
                    'stream_year':      stream_year,
                }
            },
            upsert=True
        ))
    try:
        res = db['stream_mart_demand'].bulk_write(ops, ordered=False)
        return res.upserted_count + res.modified_count
    except BulkWriteError as bwe:
        raise RuntimeError('Demand mart write failed') from bwe


def upsert_financials(db, rows, stream_year):
    """
    Upsert financial KPIs into stream_mart_financials.
    Key: (vehicle_type, year, month, day, hour, pickup_zone_id)
    """
    if not rows:
        return 0
    ops = []
    for r in rows:
        key = {
            'vehicle_type':   r['vehicle_type'],
            'year':           r['year'],
            'month':          r['month'],
            'day':            r['day'],
            'hour':           r['hour'],
            'pickup_zone_id': r.get('pickup_zone_id'),
        }
        ops.append(UpdateOne(
            filter=key,
            update={
                '$set': {
                    'total_trips':   r['total_trips'],
                    'total_revenue': r['total_revenue'],
                    'total_tips':    r['total_tips'],
                    'total_tolls':   r['total_tolls'],
                    'zone_name': r.get('zone_name'),
                    'borough': r.get('borough'),
                    'avg_revenue_per_trip': r['avg_revenue_per_trip'],
                    'avg_tip':              r['avg_tip'],
                    'updated_at':           datetime.datetime.utcnow(),
                    'stream_year':          stream_year,
                }
            },
            upsert=True
        ))
    try:
        res = db['stream_mart_financials'].bulk_write(ops, ordered=False)
        return res.upserted_count + res.modified_count
    except BulkWriteError as bwe:
        raise RuntimeError('Financial mart write failed') from bwe
