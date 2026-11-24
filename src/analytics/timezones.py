"""Convert New York local calendar hours to UTC without guessing DST folds."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo


def local_hour_to_utc(year, month, day, hour):
    local = datetime(int(year), int(month), int(day), int(hour))
    zone = ZoneInfo('America/New_York')
    candidates = set()
    for fold in (0, 1):
        instant = local.replace(tzinfo=zone, fold=fold).astimezone(timezone.utc)
        if instant.astimezone(zone).replace(tzinfo=None) == local:
            candidates.add(instant)
    if len(candidates) != 1:
        raise ValueError(f'ambiguous or nonexistent local hour: {local.isoformat()}')
    return candidates.pop()
