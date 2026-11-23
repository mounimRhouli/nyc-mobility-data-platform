"""Optional integration test for stable MongoDB writes.

Set RUN_MONGO_INTEGRATION=1 and point MONGO_* at an isolated test database.
The test drops only its randomly named collection.
"""
import os
import uuid

import pytest


@pytest.mark.integration
@pytest.mark.skipif(os.getenv('RUN_MONGO_INTEGRATION') != '1', reason='opt-in MongoDB integration test')
def test_repeated_event_write_replaces_document():
    from core.config.settings import settings
    from core.storage.mongo_client import get_client
    from src.spark_utils import get_spark, write_mongo
    from pyspark.sql import Row

    database = 'tlc_integration_test'
    collection = 'events_' + uuid.uuid4().hex
    client = get_client()
    spark = get_spark('TLC_Integration_Stable_Events', driver_memory='1g', executor_memory='1g')
    try:
        frame = spark.createDataFrame([Row(_id='event-1', value=10)])
        write_mongo(frame, database, collection, num_rows=1)
        write_mongo(frame, database, collection, num_rows=1)
        assert client[database][collection].count_documents({}) == 1
        assert client[database][collection].find_one({'_id': 'event-1'})['value'] == 10
    finally:
        client[database].drop_collection(collection)
        spark.stop()
