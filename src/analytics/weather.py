"""Join hourly demand with externally supplied hourly weather observations."""
from datetime import datetime, timezone
from math import isfinite


def utc_hour(value):
    timestamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if timestamp.tzinfo is None:
        raise ValueError('timestamps must include a timezone')
    timestamp = timestamp.astimezone(timezone.utc)
    if timestamp.minute or timestamp.second or timestamp.microsecond:
        raise ValueError('timestamps must be aligned to an hour')
    return timestamp


def join_hourly(demand_rows, weather_rows):
    """Left join demand by UTC hour, preserving unmatched weather as None."""
    weather = {}
    for row in weather_rows:
        hour = utc_hour(row['timestamp'])
        if hour in weather:
            raise ValueError(f'duplicate weather hour: {hour.isoformat()}')
        amount = float(row['precipitation_mm'])
        if not isfinite(amount) or amount < 0:
            raise ValueError('precipitation must be finite and nonnegative')
        weather[hour] = amount
    result, seen = [], set()
    for row in demand_rows:
        hour = utc_hour(row['timestamp'])
        if hour in seen:
            raise ValueError(f'duplicate demand hour: {hour.isoformat()}')
        seen.add(hour)
        trips = float(row['trips'])
        if not isfinite(trips) or trips < 0:
            raise ValueError('trip counts must be finite and nonnegative')
        amount = weather.get(hour)
        result.append({'timestamp': hour.isoformat(), 'trips': trips,
                       'precipitation_mm': amount,
                       'precipitation_present': None if amount is None else amount > 0})
    return result
