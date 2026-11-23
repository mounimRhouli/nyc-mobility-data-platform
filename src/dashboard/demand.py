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
