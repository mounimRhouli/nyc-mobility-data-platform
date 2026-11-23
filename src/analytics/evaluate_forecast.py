"""Evaluate a weekly demand baseline from an hourly CSV."""
import argparse
import csv
import json
from datetime import datetime
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.analytics.forecast import weekly_naive_backtest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv_file', type=Path, help='CSV with timestamp and trips columns')
    parser.add_argument('--test-start', required=True, help='ISO timestamp marking the holdout start')
    args = parser.parse_args()
    with args.csv_file.open(encoding='utf-8-sig', newline='') as source:
        rows = list(csv.DictReader(source))
    report = weekly_naive_backtest(
        [(datetime.fromisoformat(row['timestamp']), float(row['trips'])) for row in rows],
        datetime.fromisoformat(args.test_start))
    print(json.dumps({key: value for key, value in report.items() if key != 'results'}, indent=2))
    return 0 if report['predictions'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
