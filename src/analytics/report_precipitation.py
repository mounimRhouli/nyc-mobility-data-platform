"""Summarize a demand-weather CSV by matched weekday and hour."""
import argparse
import csv
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.analytics.precipitation import compare_precipitation


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input_csv', type=Path)
    args = parser.parse_args()
    with args.input_csv.open(encoding='utf-8-sig', newline='') as source:
        report = compare_precipitation(list(csv.DictReader(source)))
    print(json.dumps(report, indent=2))
    return 0 if report['matched_weekday_hour_groups'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
