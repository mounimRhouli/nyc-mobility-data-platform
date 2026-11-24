"""Opt-in daemon for scheduled managed monthly ingestion (UTC)."""
import os
import time
from datetime import datetime, timezone

from src.pipeline.schedule import lagged_month, run_vehicles
from src.replay_config import VEHICLES


def schedule_due(now, day, hour):
    if not 1 <= day <= 28 or not 0 <= hour <= 23:
        raise ValueError('schedule day must be 1-28 and hour must be 0-23 UTC')
    return now.day > day or (now.day == day and now.hour >= hour)


def main():
    day = int(os.getenv('BATCH_SCHEDULE_DAY', '15'))
    hour = int(os.getenv('BATCH_SCHEDULE_HOUR_UTC', '4'))
    lag = int(os.getenv('BATCH_LAG_MONTHS', '2'))
    vehicles = [value.strip() for value in os.getenv('BATCH_VEHICLES', 'yellow').split(',') if value.strip()]
    if not vehicles or any(vehicle not in VEHICLES for vehicle in vehicles):
        raise ValueError('BATCH_VEHICLES must contain valid vehicle types')
    if lag < 0:
        raise ValueError('BATCH_LAG_MONTHS must be nonnegative')
    schedule_due(datetime.now(timezone.utc), day, hour)
    last_success = None
    print(f'Monthly batch: day {day} at {hour:02d}:00 UTC; lag {lag} months; vehicles {vehicles}', flush=True)
    while True:
        now = datetime.now(timezone.utc)
        target = lagged_month(now.date(), lag)
        if schedule_due(now, day, hour) and target != last_success:
            print(f'Running batch for {target[0]}-{target[1]:02d}', flush=True)
            failures = run_vehicles(*target, vehicles, retries=1)
            if failures:
                print(f'Batch failed for: {", ".join(failures)}; will retry later', flush=True)
            else:
                last_success = target
                print('Monthly batch completed', flush=True)
        time.sleep(3600)


if __name__ == '__main__':
    main()
