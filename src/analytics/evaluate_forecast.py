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
    parser.add_argument('--compare-sarima', action='store_true', help='compare SARIMA and weekly baseline')
    parser.add_argument('--rolling-windows', type=int, default=1)
    parser.add_argument('--horizon-hours', type=int, default=24)
    parser.add_argument('--step-hours', type=int, default=24)
    args = parser.parse_args()
    with args.csv_file.open(encoding='utf-8-sig', newline='') as source:
        rows = list(csv.DictReader(source))
    observations = [(datetime.fromisoformat(row['timestamp']), float(row['trips'])) for row in rows]
    cutoff = datetime.fromisoformat(args.test_start)
    if args.compare_sarima:
        from src.analytics.compare_forecasts import compare_forecasts, rolling_origin_backtest
        if args.rolling_windows == 1:
            report = compare_forecasts(observations, cutoff)
        else:
            report = rolling_origin_backtest(observations, cutoff, args.horizon_hours,
                                             args.step_hours, args.rolling_windows)
        print(json.dumps(report, indent=2))
        return 0
    report = weekly_naive_backtest(observations, cutoff)
    print(json.dumps({key: value for key, value in report.items() if key != 'results'}, indent=2))
    return 0 if report['predictions'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
