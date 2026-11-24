"""Descriptive comparison of wet and dry demand at similar local hours."""
from collections import defaultdict
from datetime import datetime
from math import isfinite
from statistics import mean
from zoneinfo import ZoneInfo


def compare_precipitation(rows):
    groups = defaultdict(lambda: {True: [], False: []})
    missing = 0
    for row in rows:
        flag = row.get('precipitation_present')
        if flag in (None, ''):
            missing += 1
            continue
        if isinstance(flag, str):
            if flag.lower() not in ('true', 'false'):
                raise ValueError('precipitation_present must be true, false, or empty')
            flag = flag.lower() == 'true'
        if not isinstance(flag, bool):
            raise ValueError('precipitation_present must be boolean')
        timestamp = datetime.fromisoformat(row['timestamp'].replace('Z', '+00:00'))
        if timestamp.tzinfo is None:
            raise ValueError('timestamps must include a timezone')
        local = timestamp.astimezone(ZoneInfo('America/New_York'))
        count = float(row['trips'])
        if not isfinite(count) or count < 0:
            raise ValueError('trip counts must be finite and nonnegative')
        groups[(local.weekday(), local.hour)][flag].append(count)
    matched = [(key, values) for key, values in groups.items() if values[True] and values[False]]
    diffs = [mean(values[True]) - mean(values[False]) for _, values in matched]
    return {'matched_weekday_hour_groups': len(matched),
            'wet_hours': sum(len(v[True]) for _, v in matched),
            'dry_hours': sum(len(v[False]) for _, v in matched),
            'missing_weather_hours': missing,
            'mean_within_group_difference': mean(diffs) if diffs else None,
            'interpretation': 'Unweighted mean wet-minus-dry trip count across matched weekday/hour groups; descriptive association only.'}
