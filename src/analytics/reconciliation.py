"""Compare batch and replay demand aggregates without changing either dataset."""
from collections import defaultdict

KEY_FIELDS = ('vehicle_type', 'year', 'month', 'day', 'hour', 'pickup_zone_id')


def compare_counts(batch_rows, replay_rows):
    totals = defaultdict(lambda: [0, 0])
    for position, rows in enumerate((batch_rows, replay_rows)):
        for row in rows:
            key = tuple(row.get(field) for field in KEY_FIELDS)
            count = row.get('total_trips')
            if not isinstance(count, int) or isinstance(count, bool) or count < 0:
                raise ValueError('total_trips must be a nonnegative integer')
            totals[key][position] += count
    result = []
    for key, (batch, replay) in totals.items():
        if batch != replay:
            result.append({**dict(zip(KEY_FIELDS, key)), 'batch_trips': batch,
                           'replay_trips': replay, 'difference': replay - batch})
    return result
