"""Opt-in MongoDB + Spark monthly batch integration test."""
import os
import uuid
from datetime import datetime

import pytest


@pytest.mark.integration
@pytest.mark.skipif(os.getenv('RUN_MONGO_INTEGRATION') != '1', reason='opt-in MongoDB integration test')
def test_monthly_batch_retry_preserves_duplicate_trips(tmp_path, monkeypatch):
    import pandas as pd
    from pymongo import MongoClient
    from src.pipeline.monthly import process_month
    from src.spark_utils import get_spark

    uri = os.getenv('TEST_MONGO_URI', 'mongodb://admin:password123@localhost:27020/?authSource=admin')
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    prefix = 'tlc_test_' + uuid.uuid4().hex
    names = {part: prefix + '_' + part for part in ('bronze', 'silver', 'gold', 'audit')}
    for part, name in names.items():
        monkeypatch.setenv('BATCH_DB_' + part.upper(), name)
    source = tmp_path / 'yellow_tripdata_2025-01.parquet'
    lookup = tmp_path / 'taxi_zone_lookup.csv'
    lookup.write_text('LocationID,Borough,Zone,service_zone\n1,Manhattan,A,Yellow Zone\n2,Manhattan,B,Yellow Zone\n', encoding='utf-8')
    row = dict(VendorID=1, tpep_pickup_datetime=datetime(2025, 1, 1, 12),
               tpep_dropoff_datetime=datetime(2025, 1, 1, 12, 15), passenger_count=1,
               trip_distance=2.5, RatecodeID=1, store_and_fwd_flag='N', PULocationID=1,
               DOLocationID=2, payment_type=1, fare_amount=15., extra=0., mta_tax=.5,
               tip_amount=2., tolls_amount=0., improvement_surcharge=1., total_amount=18.5,
               congestion_surcharge=0., airport_fee=0., cbd_congestion_fee=0.)
    invalid = dict(row, fare_amount=-1.)
    pd.DataFrame([row, row, invalid]).to_parquet(source, index=False, coerce_timestamps='us')
    spark = get_spark('TLC_Batch_Integration', driver_memory='1g', executor_memory='1g')
    spark.conf.set('spark.sql.shuffle.partitions', '4')
    try:
        result = process_month(spark, client, source, lookup, 'yellow', 2025, 1)
        assert result['records_read_from_bronze'] == 3
        assert result['records_written_to_silver'] == 2
        assert result['records_quarantined'] == 1
        assert process_month(spark, client, source, lookup, 'yellow', 2025, 1)['status'] == 'SKIPPED'
        manifest = client[names['audit']]['monthly_manifest']
        manifest.update_one({'_id': 'yellow:2025-01'}, {'$set': {'status': 'FAILED'}})
        assert process_month(spark, client, source, lookup, 'yellow', 2025, 1)['status'] == 'SUCCESS'
        assert client[names['bronze']]['yellow_raw'].count_documents({}) == 3
        assert client[names['silver']]['trips_yellow'].count_documents({}) == 2
        assert client[names['audit']]['quarantine'].count_documents({}) == 1
        assert sum(x['total_trips'] for x in client[names['gold']]['mart_demand_volume'].find()) == 2
    finally:
        spark.stop()
        for name in names.values():
            client.drop_database(name)
        client.close()


@pytest.mark.integration
@pytest.mark.skipif(os.getenv('RUN_MONGO_INTEGRATION') != '1', reason='opt-in MongoDB integration test')
def test_other_vehicle_types_process_small_valid_files(tmp_path, monkeypatch):
    import pandas as pd
    from pymongo import MongoClient
    from src.pipeline.monthly import process_month
    from src.spark_utils import get_spark

    uri = os.getenv('TEST_MONGO_URI', 'mongodb://admin:password123@localhost:27020/?authSource=admin')
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    prefix = 'tlc_test_' + uuid.uuid4().hex
    names = {part: prefix + '_' + part for part in ('bronze', 'silver', 'gold', 'audit')}
    for part, name in names.items():
        monkeypatch.setenv('BATCH_DB_' + part.upper(), name)
    lookup = tmp_path / 'taxi_zone_lookup.csv'
    lookup.write_text('LocationID,Borough,Zone,service_zone\n1,Manhattan,A,Yellow Zone\n2,Manhattan,B,Yellow Zone\n', encoding='utf-8')
    pickup, dropoff = datetime(2025, 1, 1, 12), datetime(2025, 1, 1, 12, 15)
    records = {
        'green': dict(VendorID=2, lpep_pickup_datetime=pickup, lpep_dropoff_datetime=dropoff,
                      passenger_count=1, trip_distance=2.5, PULocationID=1, DOLocationID=2,
                      RatecodeID=1, payment_type=1, trip_type=1, fare_amount=15., total_amount=18.5,
                      extra=0., mta_tax=.5, tip_amount=2., tolls_amount=0., improvement_surcharge=1.,
                      congestion_surcharge=0., cbd_congestion_fee=0.),
        'fhv': dict(dispatching_base_num='B02617', pickup_datetime=pickup, dropOff_datetime=dropoff,
                    PUlocationID=1, DOlocationID=2, SR_Flag=0., Affiliated_base_number='B02617'),
        'hvfhv': dict(hvfhs_license_num='HV0003', dispatching_base_num='B02617',
                      request_datetime=datetime(2025, 1, 1, 11, 55), pickup_datetime=pickup,
                      dropoff_datetime=dropoff, PULocationID=1, DOLocationID=2, base_passenger_fare=15.,
                      driver_pay=10., trip_miles=2.5, sales_tax=.5, tips=2., tolls=0., bcf=1.,
                      congestion_surcharge=0., airport_fee=0., cbd_congestion_fee=0.),
    }
    spark = get_spark('TLC_Other_Vehicles_Integration', driver_memory='1g', executor_memory='1g')
    spark.conf.set('spark.sql.shuffle.partitions', '4')
    try:
        for vehicle, row in records.items():
            prefix_name = 'fhvhv' if vehicle == 'hvfhv' else vehicle
            source = tmp_path / f'{prefix_name}_tripdata_2025-01.parquet'
            pd.DataFrame([row]).to_parquet(source, index=False, coerce_timestamps='us')
            result = process_month(spark, client, source, lookup, vehicle, 2025, 1)
            assert result['records_written_to_silver'] == 1
            assert client[names['silver']][f'trips_{vehicle}'].count_documents({}) == 1
    finally:
        spark.stop()
        for name in names.values():
            client.drop_database(name)
        client.close()
