"""Join hourly demand and weather CSV files on an explicit UTC hour."""
import argparse
import csv
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.analytics.weather import join_hourly


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('demand_csv', type=Path)
    parser.add_argument('weather_csv', type=Path)
    parser.add_argument('output_csv', type=Path)
    args = parser.parse_args()
    with args.demand_csv.open(encoding='utf-8-sig', newline='') as source:
        demand = list(csv.DictReader(source))
    with args.weather_csv.open(encoding='utf-8-sig', newline='') as source:
        weather = list(csv.DictReader(source))
    rows = join_hourly(demand, weather)
    with args.output_csv.open('x', encoding='utf-8', newline='') as target:
        writer = csv.DictWriter(target, fieldnames=['timestamp', 'trips', 'precipitation_mm', 'precipitation_present'])
        writer.writeheader()
        writer.writerows(rows)
    matched = sum(row['precipitation_present'] is not None for row in rows)
    print(f'Wrote {len(rows)} rows; weather coverage: {matched}/{len(rows)}')


if __name__ == '__main__':
    main()
