"""Download hourly New York weather estimates from Open-Meteo's archive API."""
import argparse
import csv
import json
import math
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.downloads import make_session

API_URL = 'https://archive-api.open-meteo.com/v1/archive'


def weather_rows(payload, start, end):
    """Convert preceding-hour precipitation to UTC interval-start timestamps."""
    if payload.get('utc_offset_seconds') != 0:
        raise ValueError('Expected a UTC API response')
    hourly = payload.get('hourly') or {}
    hours, amounts = hourly.get('time'), hourly.get('precipitation')
    if not isinstance(hours, list) or not isinstance(amounts, list) or len(hours) != len(amounts):
        raise ValueError('Invalid hourly weather response')
    lo = datetime.combine(start, time.min, tzinfo=timezone.utc)
    hi = datetime.combine(end + timedelta(days=1), time.min, tzinfo=timezone.utc)
    rows = []
    for value, amount in zip(hours, amounts):
        observed = datetime.fromisoformat(value)
        if observed.tzinfo is None:
            observed = observed.replace(tzinfo=timezone.utc)
        hour = observed.astimezone(timezone.utc) - timedelta(hours=1)
        if lo <= hour < hi and amount is not None:
            amount = float(amount)
            if not math.isfinite(amount) or amount < 0:
                raise ValueError('Invalid precipitation value')
            rows.append({'timestamp': hour.isoformat(), 'precipitation_mm': amount})
    if not rows:
        raise ValueError('API returned no usable weather observations')
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=date.fromisoformat, required=True)
    parser.add_argument('--end', type=date.fromisoformat, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--latitude', type=float, default=40.7829)
    parser.add_argument('--longitude', type=float, default=-73.9654)
    args = parser.parse_args()
    if args.end < args.start or (args.end - args.start).days > 366:
        parser.error('choose an ordered date range of at most 367 days')
    if not (-90 <= args.latitude <= 90 and -180 <= args.longitude <= 180):
        parser.error('invalid coordinates')
    metadata_path = args.output.with_suffix(args.output.suffix + '.metadata.json')
    if args.output.exists() or metadata_path.exists():
        parser.error('output and metadata paths must not exist')
    params = {'latitude': args.latitude, 'longitude': args.longitude,
              'start_date': args.start.isoformat(), 'end_date': (args.end + timedelta(days=1)).isoformat(),
              'hourly': 'precipitation', 'timezone': 'UTC', 'precipitation_unit': 'mm'}
    with make_session() as session:
        response = session.get(API_URL, params=params, timeout=60)
        response.raise_for_status()
        payload = response.json()
    rows = weather_rows(payload, args.start, args.end)
    if (payload.get('hourly_units') or {}).get('precipitation') != 'mm':
        raise ValueError('Expected precipitation units in millimeters')
    metadata = {'source': 'Open-Meteo Historical Weather API', 'source_url': API_URL,
                'license': 'CC BY 4.0', 'license_url': 'https://open-meteo.com/en/license',
                'requested_latitude': args.latitude, 'requested_longitude': args.longitude,
                'grid_latitude': payload.get('latitude'), 'grid_longitude': payload.get('longitude'),
                'requested_start': args.start.isoformat(), 'requested_end': args.end.isoformat(),
                'time_basis': 'UTC interval start; API precipitation is for the preceding hour',
                'unit': (payload.get('hourly_units') or {}).get('precipitation'),
                'downloaded_at_utc': datetime.now(timezone.utc).isoformat(), 'rows': len(rows)}
    output_created = metadata_created = False
    try:
        with args.output.open('x', encoding='utf-8', newline='') as target:
            output_created = True
            writer = csv.DictWriter(target, fieldnames=['timestamp', 'precipitation_mm'])
            writer.writeheader()
            writer.writerows(rows)
        with metadata_path.open('x', encoding='utf-8') as target:
            metadata_created = True
            json.dump(metadata, target, indent=2)
    except Exception:
        if output_created:
            args.output.unlink(missing_ok=True)
        if metadata_created:
            metadata_path.unlink(missing_ok=True)
        raise
    print(f'Wrote {len(rows)} weather hours and {metadata_path}')


if __name__ == '__main__':
    main()
