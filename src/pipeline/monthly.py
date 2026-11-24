"""Single-month, idempotent batch ingestion using isolated managed collections.

The source file is treated as immutable. The manifest prevents overlapping runs
and refuses a changed source for an already claimed month. A failed run can be
retried with the same file; a process killed while running requires operator review.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from pymongo.errors import DuplicateKeyError
from pyspark.sql import functions as F

from core.config.settings import settings
from core.storage.mongo_client import get_client
from src.downloads import download_file, make_session
from src.paths import TAXI_ZONE_LOOKUP, raw_file_path, raw_file_url
from src.pipeline.identity import identify_rows
from src.replay_config import VEHICLES
from src.spark_utils import get_spark, read_parquet, write_mongo
from src.transformations.enrichment import enrich_trip_locations
from src.transformations.schema import (build_yellow_silver, build_green_silver,
                                         build_fhv_silver, build_hvfhv_silver, normalize_fhv_fields)
from src.transformations.tlc_rules import (YELLOW_RULES, GREEN_RULES, FHV_RULES, HVFHV_RULES,
                                             apply_quality_flags, route_quarantine)

RULES = {'yellow': YELLOW_RULES, 'green': GREEN_RULES, 'fhv': FHV_RULES, 'hvfhv': HVFHV_RULES}
BUILDERS = {'yellow': build_yellow_silver, 'green': build_green_silver,
            'fhv': build_fhv_silver, 'hvfhv': build_hvfhv_silver}


def checksum(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def claim_manifest(collection, key, digest, run_id):
    """Claim a month, skip a completed matching source, or retry a failed one."""
    document = {'_id': key, 'checksum': digest, 'status': 'RUNNING', 'run_id': run_id,
                'started_at': datetime.now(timezone.utc)}
    try:
        collection.insert_one(document)
        return True
    except DuplicateKeyError:
        existing = collection.find_one({'_id': key})
        if not existing or existing.get('checksum') != digest:
            raise RuntimeError('Source changed for this month; use a new managed namespace or rebuild after review')
        if existing.get('status') == 'SUCCESS':
            return False
        if existing.get('status') != 'FAILED':
            raise RuntimeError('This month is already running or requires operator recovery')
        result = collection.update_one({'_id': key, 'checksum': digest, 'status': 'FAILED'},
                                       {'$set': {'status': 'RUNNING', 'run_id': run_id,
                                                 'started_at': datetime.now(timezone.utc)},
                                        '$unset': {'error': '', 'finished_at': ''}})
        if result.modified_count != 1:
            raise RuntimeError('Another process claimed this month')
        return True


def process_month(spark, client, source, lookup, vehicle, year, month):
    source, lookup = Path(source), Path(lookup)
    if vehicle not in VEHICLES or not (2009 <= year <= 9999 and 1 <= month <= 12):
        raise ValueError('Invalid vehicle, year or month')
    if not source.is_file() or not lookup.is_file():
        raise FileNotFoundError('Source Parquet and taxi zone lookup must exist')
    expected_name = settings.TLC_FILE_PATTERNS[vehicle].format(year=year, month=month)
    if source.name != expected_name:
        raise ValueError(f'Source file must be named {expected_name}')
    digest = checksum(source)
    lookup_digest = checksum(lookup)
    # Bump this version when transformation semantics change.
    input_signature = hashlib.sha256(f'v1:{digest}:{lookup_digest}'.encode('ascii')).hexdigest()
    run_id = uuid.uuid4().hex
    key = f'{vehicle}:{year:04d}-{month:02d}'
    bronze_db = os.getenv('BATCH_DB_BRONZE', 'tlc_batch_bronze')
    silver_db = os.getenv('BATCH_DB_SILVER', 'tlc_batch_silver')
    gold_db = os.getenv('BATCH_DB_GOLD', 'tlc_batch_gold')
    audit_db = os.getenv('BATCH_DB_AUDIT', 'tlc_batch_audit')
    manifest = client[audit_db]['monthly_manifest']
    if not claim_manifest(manifest, key, input_signature, run_id):
        return {'status': 'SKIPPED', 'source_checksum': digest}
    started = datetime.now(timezone.utc)
    data = None
    try:
        # TLC timestamps represent New York local trip times. Use a fixed session
        # zone for reproducible serialization and calendar-hour aggregation.
        spark.conf.set('spark.sql.session.timeZone', 'America/New_York')
        raw = read_parquet(spark, str(source))
        data = identify_rows(raw, digest, vehicle).withColumn('_meta', F.struct(
            F.lit(vehicle).alias('vehicle_type'), F.lit(run_id).alias('run_id'),
            F.current_timestamp().alias('ingestion_time'), F.lit(source.name).alias('source_file'))).cache()
        input_count = data.count()
        if input_count == 0:
            raise ValueError('Source contains no records')
        write_mongo(data.withColumn('_id', F.col('_event_id')), bronze_db, f'{vehicle}_raw', num_rows=input_count)
        flagged = apply_quality_flags(data, RULES[vehicle])
        valid, rejected = route_quarantine(flagged)
        if vehicle == 'fhv':
            valid = normalize_fhv_fields(valid)
        valid_count = valid.count()
        rejected_count = rejected.count()
        zones = spark.read.option('header', 'true').option('inferSchema', 'true').csv(str(lookup))
        enriched = enrich_trip_locations(valid, zones)
        silver = BUILDERS[vehicle](enriched, run_id)
        if valid_count:
            write_mongo(silver, silver_db, f'trips_{vehicle}', num_rows=valid_count)
        if rejected_count:
            quarantine = rejected.select(F.col('_event_id').alias('_id'),
                F.current_timestamp().alias('quarantined_at'), F.lit(run_id).alias('run_id'),
                F.lit(f'batch_{vehicle}').alias('pipeline'), F.col('_rejection_reason').alias('reason'),
                F.col('quality_flags').alias('quality_flags'), F.lit(source.name).alias('source_file'),
                F.struct(*[F.col(name) for name in raw.columns]).alias('raw_record'))
            write_mongo(quarantine, audit_db, 'quarantine', num_rows=rejected_count)
        if valid_count:
            demand = (silver.select(F.col('datetimes.pickup').alias('pickup'),
                                    F.col('locations.pickup.zone_id').alias('pickup_zone_id'),
                                    F.col('locations.pickup.zone').alias('zone_name'),
                                    F.col('locations.pickup.borough').alias('borough'))
                      .withColumn('year', F.year('pickup')).withColumn('month', F.month('pickup'))
                      .withColumn('day', F.dayofmonth('pickup')).withColumn('hour', F.hour('pickup'))
                      .withColumn('vehicle_type', F.lit(vehicle))
                      .groupBy('vehicle_type', 'year', 'month', 'day', 'hour', 'pickup_zone_id', 'zone_name', 'borough')
                      .agg(F.count('*').alias('total_trips')))
            key_columns = ['vehicle_type', 'year', 'month', 'day', 'hour', 'pickup_zone_id']
            demand = demand.withColumn('_id', F.sha2(F.concat_ws('|', F.lit(digest),
                          *[F.coalesce(F.col(name).cast('string'), F.lit('<null>')) for name in key_columns]), 256))
            write_mongo(demand, gold_db, 'mart_demand_volume')
        if checksum(source) != digest or checksum(lookup) != lookup_digest:
            raise RuntimeError('Source or lookup changed during processing; review partial outputs before retrying')
        finished = datetime.now(timezone.utc)
        summary = {'records_read_from_bronze': input_count, 'records_written_to_silver': valid_count,
                   'records_quarantined': rejected_count}
        audit = {'execution_id': run_id, 'pipeline_name': f'batch_{vehicle}', 'status': 'SUCCESS',
                 'start_time': started.isoformat(), 'end_time': finished.isoformat(),
                 'duration_seconds': (finished - started).total_seconds(), 'output_summary': summary,
                 'quality_checks': [], 'errors': [], 'source_checksum': digest}
        client[audit_db]['pipeline_runs'].replace_one({'execution_id': run_id}, audit, upsert=True)
        result = manifest.update_one({'_id': key, 'run_id': run_id, 'status': 'RUNNING'},
                                     {'$set': {'status': 'SUCCESS', 'finished_at': finished, 'summary': summary}})
        if result.modified_count != 1:
            raise RuntimeError('Manifest ownership was lost before completion')
        return {'status': 'SUCCESS', **summary}
    except Exception as exc:
        try:
            client[audit_db]['pipeline_runs'].replace_one(
                {'execution_id': run_id},
                {'execution_id': run_id, 'pipeline_name': f'batch_{vehicle}',
                 'status': 'FAILED', 'start_time': started.isoformat(),
                 'end_time': datetime.now(timezone.utc).isoformat(),
                 'errors': [{'error_type': type(exc).__name__, 'error_message': str(exc)}]},
                upsert=True)
        except Exception:
            pass  # Keep the original failure; the manifest is updated below.
        manifest.update_one({'_id': key, 'run_id': run_id, 'status': 'RUNNING'},
                            {'$set': {'status': 'FAILED', 'error': str(exc),
                                      'finished_at': datetime.now(timezone.utc)}})
        raise
    finally:
        if data is not None:
            data.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--year', type=int, required=True)
    parser.add_argument('--month', type=int, choices=range(1, 13), required=True)
    parser.add_argument('--vehicle', choices=VEHICLES, required=True)
    parser.add_argument('--source', type=Path)
    parser.add_argument('--lookup', type=Path)
    args = parser.parse_args()
    source = args.source or raw_file_path(args.vehicle, args.year, args.month)
    lookup = args.lookup or TAXI_ZONE_LOOKUP
    with make_session(settings.MAX_RETRIES) as session:
        if not source.exists():
            if args.source:
                parser.error('explicit source file does not exist')
            download_file(raw_file_url(args.vehicle, args.year, args.month), source, session, settings.HTTP_TIMEOUT)
        if not lookup.exists():
            if args.lookup:
                parser.error('explicit lookup file does not exist')
            download_file(f'{settings.TLC_LOOKUP_URL}/taxi_zone_lookup.csv', lookup, session, settings.HTTP_TIMEOUT)
    spark = get_spark('TLC_Monthly_Batch')
    try:
        print(process_month(spark, get_client(), source, lookup, args.vehicle, args.year, args.month))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
