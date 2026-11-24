"""Compare one month of batch and replay demand marts."""
import argparse
import csv
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pymongo import MongoClient
from src.analytics.reconciliation import KEY_FIELDS, compare_counts
from src.replay_config import VEHICLES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', required=True, type=int)
    parser.add_argument('--month', required=True, type=int, choices=range(1, 13))
    parser.add_argument('--vehicle', required=True, choices=VEHICLES)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    client = MongoClient(host=os.getenv('MONGO_HOST', 'localhost'),
                         port=int(os.getenv('MONGO_PORT', '27020')),
                         username=os.getenv('MONGO_USER', 'admin'),
                         password=os.getenv('MONGO_PASSWORD', 'password123'),
                         authSource=os.getenv('MONGO_AUTH_DB', 'admin'),
                         serverSelectionTimeoutMS=3000)
    query = {'year': args.year, 'month': args.month, 'vehicle_type': args.vehicle}
    projection = {key: 1 for key in KEY_FIELDS}
    projection.update({'_id': 0, 'total_trips': 1})
    try:
        batch = list(client[os.getenv('MONGO_DB_GOLD', 'tlc_gold')]['mart_demand_volume'].find(query, projection))
        replay_query = {**query, 'stream_year': args.year}
        replay = list(client[os.getenv('MONGO_DB_GOLD_STREAM', 'tlc_gold_stream')]['stream_mart_demand'].find(replay_query, projection))
        if not batch or not replay:
            raise ValueError('Both marts must contain records for the selected period and vehicle')
        differences = compare_counts(batch, replay)
        with args.output.open('x', encoding='utf-8', newline='') as output:
            writer = csv.DictWriter(output, fieldnames=[*KEY_FIELDS, 'batch_trips', 'replay_trips', 'difference'])
            writer.writeheader()
            writer.writerows(differences)
        print(f'Compared {len(batch)} batch and {len(replay)} replay rows; {len(differences)} differing groups')
        return 1 if differences else 0
    finally:
        client.close()


if __name__ == '__main__':
    raise SystemExit(main())
