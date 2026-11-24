"""
Auto-generated from 01_stream_inference.ipynb
"""
import sys
sys.path.insert(0, "/home/jovyan/work")


import os
import time
import datetime
import hashlib
from itertools import islice
import joblib
import numpy as np
import pandas as pd
from pathlib import Path
from pymongo import MongoClient

from pyspark.sql import functions as F
from functools import reduce

from src.spark_utils import get_spark, read_mongo
from core.config.settings import settings
from src.replay_config import stream_year
from src.anomaly_store import replace_predictions
from src.analytics.model_monitor import FeatureMonitor
from core.storage.mongo_client import get_client

# ── Config ────────────────────────────────────────────────────────────────────
MODELS_DIR          = Path(os.getenv('ML_MODELS_DIR', '/home/jovyan/work/data/models'))
STREAM_YEAR         = stream_year()
POLL_INTERVAL_SECONDS = 30
SILVER_COLLECTIONS  = ['trips_yellow', 'trips_green', 'trips_fhv', 'trips_hvfhv']

# Features expected by Isolation Forest
from src.model_contract import TRIP_FEATURES as IF_FEATURES, validate_feature_contract

print('Imports OK.')
print(f'Models dir: {MODELS_DIR}')

# ── Load pre-trained models (once, in driver) ──────────────────────────────
isolation_forest = joblib.load(MODELS_DIR / 'isolation_forest_anomaly.pkl')
anomaly_scaler   = joblib.load(MODELS_DIR / 'anomaly_scaler.pkl')

# Stable model version changes whenever either model artifact changes.
model_hash = hashlib.sha256()
for artifact in ('isolation_forest_anomaly.pkl', 'anomaly_scaler.pkl'):
    with (MODELS_DIR / artifact).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''):
            model_hash.update(block)
MODEL_VERSION = model_hash.hexdigest()

# Reject a zone-aggregate model used with unrelated per-trip inputs.
validate_feature_contract(anomaly_scaler, IF_FEATURES)

print(f'Isolation Forest loaded  : contamination={isolation_forest.contamination}')
print(f'Anomaly scaler loaded    : features={anomaly_scaler.n_features_in_}')

# KMeans for zone segment (optional enrichment)
try:
    kmeans        = joblib.load(MODELS_DIR / 'kmeans_zones.pkl')
    kmeans_scaler = joblib.load(MODELS_DIR / 'kmeans_scaler.pkl')
    KMEANS_AVAILABLE = True
    print(f'KMeans loaded            : k={kmeans.n_clusters}')
except Exception as e:
    KMEANS_AVAILABLE = False
    print(f'KMeans not available     : {e}')

spark = get_spark('TLC_Stream_Inference')
spark.conf.set('spark.sql.shuffle.partitions', '50')
print(f'Spark {spark.version} ready.')

def run_inference(df_pd: pd.DataFrame) -> pd.DataFrame:
    """
    Apply Isolation Forest to a pandas DataFrame of Silver records.
    Returns the DataFrame with added columns:
      - anomaly_score  : raw Isolation Forest decision function score
      - is_anomaly     : True if the model flags the record as anomalous
      - anomaly_label  : 'ANOMALY' | 'NORMAL'
    """
    missing = [name for name in IF_FEATURES if name not in df_pd.columns]
    if missing:
        raise ValueError(f"Missing inference features: {missing}")
    X = df_pd[IF_FEATURES].replace([np.inf, -np.inf], np.nan).fillna(0)

    X_scaled = anomaly_scaler.transform(X)
    scores   = isolation_forest.decision_function(X_scaled)   # higher = more normal
    preds    = isolation_forest.predict(X_scaled)             # -1 = anomaly, 1 = normal

    df_pd = df_pd.copy()
    df_pd['anomaly_score'] = scores.round(4)
    df_pd['is_anomaly']    = (preds == -1)
    df_pd['anomaly_label'] = np.where(preds == -1, 'ANOMALY', 'NORMAL')
    return df_pd


print('run_inference() defined.')

def poll_and_infer(spark, db, last_processed_ts):
    """
    One polling cycle:
    Rescore the configured Silver year in bounded batches and upsert by model and trip ID.
    Deleted source records and older model versions are retained.
    """
    poll_start = datetime.datetime.utcnow()

    # Full-year recomputation is intentionally simple and retry-safe for demos.
    # For larger deployments replace it with a durable incremental design.
    existing = set(get_client()[settings.MONGO_DB_SILVER].list_collection_names())
    dfs = []
    for coll in SILVER_COLLECTIONS:
        if coll in existing:
            frame = read_mongo(spark, settings.MONGO_DB_SILVER, coll)
            dfs.append(frame.filter(F.col('_meta.source_year') == STREAM_YEAR))
    if not dfs:
        print('  No Silver collections available.')
        return last_processed_ts

    unified = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    projected = unified.select(
        F.when(F.col('_id').isNotNull(), F.concat_ws(':', F.col('_meta.vehicle_type'),
               F.col('_id').cast('string'))).alias('source_id'),
        F.col('_meta.vehicle_type').alias('vehicle_type'),
        F.col('_meta.run_id').alias('stream_run_id'),
        F.col('_meta.processed_at').alias('processed_at'),
        F.col('_meta.source_year').alias('source_year'),
        F.col('datetimes.pickup').alias('pickup_dt'),
        F.col('locations.pickup.zone_id').alias('pickup_zone_id'),
        F.col('locations.pickup.borough').alias('borough'),
        F.col('financials.fare_amount').alias('fare_amount'),
        F.col('financials.tip_amount').alias('tip_amount'),
        F.col('financials.total_amount').alias('total_amount'),
        F.col('metrics.distance_miles').alias('trip_distance'),
        F.col('datetimes.duration_minutes').alias('duration_min'),
        F.col('metrics.passenger_count').alias('passenger_count'),
    )
    iterator = projected.toLocalIterator()
    processed = anomalies = 0
    monitor = FeatureMonitor(IF_FEATURES, anomaly_scaler)
    while True:
        chunk = list(islice(iterator, 1000))
        if not chunk:
            break
        input_frame = pd.DataFrame([row.asDict() for row in chunk])
        monitor.update(input_frame)
        result = run_inference(input_frame)
        result['pickup_dt'] = result['pickup_dt'].astype(str)
        result['processed_at'] = result['processed_at'].astype(str)
        result['detected_at'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        result['stream_year'] = STREAM_YEAR
        records = result.replace({np.nan: None}).to_dict(orient='records')
        replace_predictions(db['stream_mart_anomalies'], records, MODEL_VERSION)
        processed += len(records)
        anomalies += int(result['is_anomaly'].sum())
    poll_end = datetime.datetime.utcnow()
    if processed:
        db['stream_model_monitor'].replace_one(
            {'_id': f'{MODEL_VERSION}:{STREAM_YEAR}'},
            {'_id': f'{MODEL_VERSION}:{STREAM_YEAR}', 'model_version': MODEL_VERSION,
             'stream_year': STREAM_YEAR, 'updated_at': poll_end,
             'records_scored': processed, 'anomaly_rate': anomalies / processed,
             'features': monitor.report()}, upsert=True)
    print(f'  Scored {processed:,} trips; {anomalies:,} flagged. '
          f'Poll duration: {(poll_end - poll_start).total_seconds():.1f}s')
    return poll_end.isoformat()


print('poll_and_infer() defined.')

# ── Ensure TTL index for anomalies (optional: auto-delete after 7 days) ──
client = get_client()
db = client[settings.MONGO_DB_GOLD_STREAM]

db['stream_mart_anomalies'].create_index(
    'detected_at',
    name='ttl_7days',
    background=True,
)
db['stream_mart_anomalies'].create_index(
    [('vehicle_type', 1), ('pickup_zone_id', 1), ('detected_at', -1)],
    name='anomaly_lookup',
    background=True,
)
print('Indexes ready for stream_mart_anomalies.')


if __name__ == "__main__":
    # ── Main polling loop ─────────────────────────────────────────────────────────
    last_processed_ts = '1970-01-01T00:00:00'
    poll_count = 0
    
    print('Starting ML Stream Inference polling loop...')
    print(f'Rescoring {STREAM_YEAR} Silver records every {POLL_INTERVAL_SECONDS}s.')
    print('To stop: interrupt the kernel (■ button).')
    print('-' * 60)
    
    try:
        while True:
            poll_count += 1
            ts_now = datetime.datetime.utcnow().strftime('%H:%M:%S')
            print(f'\n[Inference Poll #{poll_count} @ {ts_now}]')
    
            last_processed_ts = poll_and_infer(spark, db, last_processed_ts)
    
            print(f'  Next poll in {POLL_INTERVAL_SECONDS}s...')
            time.sleep(POLL_INTERVAL_SECONDS)
    
    except KeyboardInterrupt:
        print(f'\nML Inference loop stopped after {poll_count} polls.')
    
