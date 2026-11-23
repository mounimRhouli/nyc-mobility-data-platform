"""Time-aware evaluation for hourly demand forecasts."""
from __future__ import annotations

from datetime import datetime, timedelta
from math import isfinite
from statistics import mean


def weekly_naive_backtest(observations, test_start):
    """Predict each held-out hour from the same hour one week earlier.

    Observations are (datetime, nonnegative count) pairs. Earlier held-out
    observations may be used in later predictions, simulating rolling evaluation.
    """
    values = {}
    for timestamp, count in observations:
        if not isinstance(timestamp, datetime):
            raise ValueError('timestamps must be datetime values')
        if timestamp.minute or timestamp.second or timestamp.microsecond:
            raise ValueError('timestamps must be aligned to an hour')
        if timestamp in values:
            raise ValueError(f'duplicate timestamp: {timestamp.isoformat()}')
        count = float(count)
        if not isfinite(count) or count < 0:
            raise ValueError('trip counts must be finite and nonnegative')
        values[timestamp] = count
    if not isinstance(test_start, datetime):
        raise ValueError('test_start must be a datetime')

    results = []
    total = 0
    for timestamp in sorted(values):
        if timestamp < test_start:
            continue
        total += 1
        previous = timestamp - timedelta(days=7)
        if previous not in values:
            continue
        actual, predicted = values[timestamp], values[previous]
        results.append({'timestamp': timestamp, 'actual': actual, 'predicted': predicted,
                        'absolute_error': abs(actual - predicted)})
    return {'observations': total, 'predictions': len(results),
            'coverage': len(results) / total if total else None,
            'mae': mean(row['absolute_error'] for row in results) if results else None,
            'results': results}
