"""Server-side query construction for historical demand analytics."""


def demand_pipeline(year, vehicles, boroughs):
    if not vehicles or not boroughs:
        return []
    return [
        {'$match': {'year': int(year), 'vehicle_type': {'$in': list(vehicles)},
                    'borough': {'$in': list(boroughs)}}},
        {'$group': {'_id': {'month': '$month', 'hour': '$hour', 'borough': '$borough'},
                    'trips': {'$sum': '$total_trips'}}},
        {'$project': {'_id': 0, 'month': '$_id.month', 'hour': '$_id.hour',
                      'borough': '$_id.borough', 'trips': 1}},
        {'$sort': {'month': 1, 'hour': 1, 'borough': 1}},
    ]


def zone_demand_pipeline(year, vehicles, boroughs):
    if not vehicles or not boroughs:
        return []
    return [
        {'$match': {'year': int(year), 'vehicle_type': {'$in': list(vehicles)},
                    'borough': {'$in': list(boroughs)}, 'pickup_zone_id': {'$ne': None}}},
        {'$group': {'_id': '$pickup_zone_id', 'trips': {'$sum': '$total_trips'},
                    'zone_name': {'$first': '$zone_name'}}},
        {'$project': {'_id': 0, 'pickup_zone_id': '$_id', 'zone_name': 1, 'trips': 1}},
    ]


def compare_totals(baseline, current):
    """Return absolute and relative change, keeping zero baselines undefined."""
    difference = current - baseline
    return {'difference': difference, 'relative_change': difference / baseline if baseline else None}
