"""Opt-in Kafka -> Silver -> Gold replay and restart test.

Run inside an isolated Linux/container environment with Kafka and MongoDB
available. All topic and database names are randomly generated for this test.
"""
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import pytest


@pytest.mark.integration
@pytest.mark.skipif(os.getenv('RUN_STREAM_E2E') != '1' or os.name != 'posix',
                    reason='opt-in Linux Kafka and MongoDB integration test')
def test_replay_and_gold_restart_are_idempotent(tmp_path):
    import pandas as pd
    from kafka.admin import KafkaAdminClient
    from pymongo import MongoClient

    root = Path(__file__).resolve().parents[1]
    token = uuid.uuid4().hex
    topic = 'tlc-e2e-' + token
    names = {part: 'tlc_e2e_' + token + '_' + part for part in ('silver', 'gold', 'stream', 'audit')}
    uri = os.getenv('TEST_MONGO_URI', 'mongodb://admin:password123@mongodb:27017/?authSource=admin')
    bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
    mongo = MongoClient(uri, serverSelectionTimeoutMS=5000)
    env = dict(os.environ, DATA_DIR=str(tmp_path), TLC_STREAM_YEAR='2025', TLC_REPLAY_VEHICLE='yellow',
               KAFKA_TOPIC_YELLOW=topic, KAFKA_BOOTSTRAP_SERVERS=bootstrap,
               MONGO_DB_SILVER=names['silver'], MONGO_DB_GOLD=names['gold'],
               MONGO_DB_GOLD_STREAM=names['stream'], MONGO_DB_AUDIT=names['audit'],
               SPARK_MASTER='local[2]', SPARK_DRIVER_MEMORY='1g', SPARK_EXECUTOR_MEMORY='1g',
               SPARK_SHUFFLE_PARTITIONS='4', PYTHONPATH=str(root), PYTHONUNBUFFERED='1')
    raw = tmp_path / 'raw'
    (raw / 'yellow').mkdir(parents=True)
    (raw / 'lookup').mkdir(parents=True)
    (raw / 'lookup' / 'taxi_zone_lookup.csv').write_text(
        'LocationID,Borough,Zone,service_zone\n1,Manhattan,A,Yellow Zone\n2,Manhattan,B,Yellow Zone\n', encoding='utf-8')
    row = dict(VendorID=1, tpep_pickup_datetime=datetime(2025, 1, 1, 12),
               tpep_dropoff_datetime=datetime(2025, 1, 1, 12, 15), passenger_count=1,
               trip_distance=2.5, RatecodeID=1, store_and_fwd_flag='N', PULocationID=1,
               DOLocationID=2, payment_type=1, fare_amount=15., extra=0., mta_tax=.5,
               tip_amount=2., tolls_amount=0., improvement_surcharge=1., total_amount=18.5,
               congestion_surcharge=0., Airport_fee=0., cbd_congestion_fee=0.)
    pd.DataFrame([row]).to_parquet(raw / 'yellow' / 'yellow_tripdata_2025-01.parquet',
                                  index=False, coerce_timestamps='us')
    processes = []
    logs = []

    def launch(script):
        log = (tmp_path / (Path(script).stem + '-' + uuid.uuid4().hex + '.log')).open('w+', encoding='utf-8')
        logs.append(log)
        process = subprocess.Popen([sys.executable, str(root / script)], cwd=root, env=env,
                                   stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        processes.append(process)
        return process

    def stop(process):
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGTERM)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=10)

    def wait_for(predicate, process, seconds=180):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if predicate():
                return
            if process.poll() is not None:
                raise AssertionError(f'Worker exited with status {process.returncode}')
            time.sleep(2)
        raise AssertionError('Timed out waiting for pipeline output')

    try:
        consumer = launch('lambda/speed_layer/silver_stream_yellow.py')
        for _ in range(2):
            subprocess.run([sys.executable, str(root / 'lambda/producer/kafka_simulator.py')],
                           cwd=root, env=env, check=True, timeout=60, capture_output=True)
        runs = mongo[names['audit']]['pipeline_runs']
        def consumed_both():
            return sum((item.get('output_summary') or {}).get('records_read_from_bronze', 0)
                       for item in runs.find({'mode': 'streaming_kafka'})) >= 2
        wait_for(consumed_both, consumer)
        assert mongo[names['silver']]['trips_yellow'].count_documents({}) == 1
        mongo[names['gold']]['dim_zone'].insert_many([
            {'zone_id': 1, 'zone_name': 'A', 'borough': 'Manhattan'},
            {'zone_id': 2, 'zone_name': 'B', 'borough': 'Manhattan'}])
        gold = launch('lambda/speed_layer/gold_stream_marts.py')
        mart = mongo[names['stream']]['stream_mart_demand']
        wait_for(lambda: mart.count_documents({'total_trips': 1}) == 1, gold)
        updated = mart.find_one()['updated_at']
        stop(gold)
        gold = launch('lambda/speed_layer/gold_stream_marts.py')
        wait_for(lambda: (mart.find_one() or {}).get('updated_at', updated) > updated, gold)
        assert mart.find_one()['total_trips'] == 1
        assert mongo[names['silver']]['trips_yellow'].count_documents({}) == 1
    finally:
        for process in processes:
            stop(process)
        for log in logs:
            log.flush()
            if sys.exc_info()[0] is not None:
                log.seek(0)
                print(log.read()[-12000:])
            log.close()
        for name in names.values():
            mongo.drop_database(name)
        mongo.close()
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=10000)
            admin.delete_topics([topic])
            admin.close()
        except Exception as exc:
            print(f'Could not delete temporary test topic {topic}: {exc}')
