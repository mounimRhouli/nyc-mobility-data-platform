"""Run the managed monthly pipeline for one or more vehicles."""
from __future__ import annotations

import argparse
import subprocess
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.replay_config import VEHICLES


def lagged_month(today, lag):
    if lag < 0:
        raise ValueError('lag must be nonnegative')
    index = today.year * 12 + today.month - 1 - lag
    return index // 12, index % 12 + 1


def run_vehicles(year, month, vehicles, retries=1, runner=subprocess.run):
    if retries < 0 or retries > 5:
        raise ValueError('retries must be between 0 and 5')
    failures = []
    for vehicle in vehicles:
        command = [sys.executable, '-m', 'src.pipeline.monthly', '--year', str(year),
                   '--month', str(month), '--vehicle', vehicle]
        for attempt in range(retries + 1):
            print(f'Processing {vehicle} {year}-{month:02d}; attempt {attempt + 1}', flush=True)
            if runner(command, check=False).returncode == 0:
                break
        else:
            failures.append(vehicle)
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', type=int)
    parser.add_argument('--month', type=int, choices=range(1, 13))
    parser.add_argument('--lag-months', type=int, default=2,
                        help='when year/month are omitted, attempt this many months before today')
    parser.add_argument('--vehicle', nargs='+', choices=VEHICLES, required=True)
    parser.add_argument('--retries', type=int, default=1)
    args = parser.parse_args()
    if (args.year is None) != (args.month is None):
        parser.error('provide both --year and --month, or neither')
    year, month = ((args.year, args.month) if args.year is not None
                   else lagged_month(date.today(), args.lag_months))
    failures = run_vehicles(year, month, args.vehicle, args.retries)
    if failures:
        print(f'Failed vehicles: {", ".join(failures)}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
