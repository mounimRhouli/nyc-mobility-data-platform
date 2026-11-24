"""Train a reproducible trip-level Isolation Forest from a CSV export."""
from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from src.model_contract import TRIP_FEATURES


def train_trip_model(frame, train_until, contamination=0.05):
    """Train on rows before a UTC cutoff and evaluate anomaly rate after it."""
    required = ['timestamp', *TRIP_FEATURES]
    missing = [name for name in required if name not in frame.columns]
    if missing:
        raise ValueError(f'Missing columns: {missing}')
    times = pd.to_datetime(frame['timestamp'], utc=True, errors='raise')
    cutoff = pd.to_datetime(train_until, utc=True, errors='raise')
    features = frame[TRIP_FEATURES].apply(pd.to_numeric, errors='raise').replace([np.inf, -np.inf], np.nan).fillna(0)
    train, test = features[times < cutoff], features[times >= cutoff]
    if len(train) < 2 or len(test) < 1:
        raise ValueError('Need at least two training rows and one holdout row')
    if not 0 < contamination <= 0.5:
        raise ValueError('contamination must be greater than 0 and at most 0.5')
    scaler = StandardScaler().fit(train)
    model = IsolationForest(n_estimators=200, contamination=contamination, random_state=42, n_jobs=-1)
    model.fit(scaler.transform(train))
    predictions = model.predict(scaler.transform(test))
    return model, scaler, {'train_rows': len(train), 'holdout_rows': len(test),
                           'holdout_anomaly_rate': float((predictions == -1).mean())}


def file_checksum(path):
    digest = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv_file', type=Path)
    parser.add_argument('--train-until', required=True, help='UTC-compatible holdout start timestamp')
    parser.add_argument('--output-dir', required=True, type=Path, help='New model directory; must not exist')
    parser.add_argument('--contamination', type=float, default=0.05)
    args = parser.parse_args()
    digest = file_checksum(args.csv_file)
    frame = pd.read_csv(args.csv_file)
    model, scaler, metrics = train_trip_model(frame, args.train_until, args.contamination)
    if file_checksum(args.csv_file) != digest:
        raise RuntimeError('Training source changed during processing')
    args.output_dir.mkdir(parents=True, exist_ok=False)
    joblib.dump(model, args.output_dir / 'isolation_forest_anomaly.pkl')
    joblib.dump(scaler, args.output_dir / 'anomaly_scaler.pkl')
    metadata = {'model_type': 'trip_isolation_forest', 'features': TRIP_FEATURES,
                'train_until': args.train_until, 'contamination': args.contamination,
                'source_sha256': digest, 'trained_at_utc': datetime.now(timezone.utc).isoformat(),
                'scikit_learn_version': sklearn.__version__, **metrics}
    (args.output_dir / 'metadata.json').write_text(json.dumps(metadata, indent=2), encoding='utf-8')
    print(json.dumps(metadata, indent=2))


if __name__ == '__main__':
    main()
