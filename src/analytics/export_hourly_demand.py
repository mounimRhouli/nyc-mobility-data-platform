"""Export one vehicle and borough's hourly Gold demand to UTC CSV."""
import argparse
import csv
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pymongo import MongoClient
from src.analytics.timezones import local_hour_to_utc
from src.replay_config import VEHICLES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', type=int, required=True)
    parser.add_argument('--month', type=int, required=True, choices=range(1, 13))
    parser.add_argument('--vehicle', required=True, choices=VEHICLES)
    parser.add_argument('--borough', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--skip-ambiguous', action='store_true',
                        help='omit ambiguous/nonexistent New York local hours')
    args = parser.parse_args()
    client = MongoClient(host=os.getenv('MONGO_HOST', 'localhost'),
                         port=int(os.getenv('MONGO_PORT', '27020')),
                         username=os.getenv('MONGO_USER', 'admin'),
                         password=os.getenv('MONGO_PASSWORD', 'password123'),
                         authSource=os.getenv('MONGO_AUTH_DB', 'admin'), serverSelectionTimeoutMS=3000)
    pipeline = [{'$match': {'year': args.year, 'month': args.month,
                            'vehicle_type': args.vehicle, 'borough': args.borough}},
                {'$group': {'_id': {'year': '$year', 'month': '$month', 'day': '$day', 'hour': '$hour'},
                            'trips': {'$sum': '$total_trips'}}}]
    try:
        collection = client[os.getenv('MONGO_DB_GOLD', 'tlc_gold')]['mart_demand_volume']
        rows, skipped = [], 0
        for doc in collection.aggregate(pipeline, allowDiskUse=True):
            key = doc['_id']
            try:
                timestamp = local_hour_to_utc(key['year'], key['month'], key['day'], key['hour'])
            except (ValueError, TypeError):
                if not args.skip_ambiguous:
                    raise
                skipped += 1
                continue
            rows.append({'timestamp': timestamp.isoformat(), 'trips': doc['trips']})
        if not rows:
            raise ValueError('No exportable hours matched the filters')
        rows.sort(key=lambda row: row['timestamp'])
        with args.output.open('x', encoding='utf-8', newline='') as target:
            writer = csv.DictWriter(target, fieldnames=['timestamp', 'trips'])
            writer.writeheader()
            writer.writerows(rows)
        print(f'Exported {len(rows)} hourly rows; skipped {skipped} ambiguous or invalid hours')
    finally:
        client.close()


if __name__ == '__main__':
    main()
