"""Manifest concurrency and replay guards against MongoDB."""
import os
import uuid
import pytest


@pytest.mark.integration
@pytest.mark.skipif(os.getenv('RUN_MONGO_INTEGRATION') != '1', reason='opt-in MongoDB integration test')
def test_manifest_guards_success_failure_and_changed_source():
    from pymongo import MongoClient
    from src.pipeline.monthly import claim_manifest
    client = MongoClient(os.getenv('TEST_MONGO_URI', 'mongodb://admin:password123@localhost:27020/?authSource=admin'))
    collection = client['tlc_integration_test']['manifest_' + uuid.uuid4().hex]
    try:
        assert claim_manifest(collection, 'yellow:2025-01', 'same', 'run-1')
        with pytest.raises(RuntimeError, match='already running'):
            claim_manifest(collection, 'yellow:2025-01', 'same', 'run-2')
        collection.update_one({'_id': 'yellow:2025-01'}, {'$set': {'status': 'FAILED'}})
        assert claim_manifest(collection, 'yellow:2025-01', 'same', 'run-2')
        collection.update_one({'_id': 'yellow:2025-01'}, {'$set': {'status': 'SUCCESS'}})
        assert claim_manifest(collection, 'yellow:2025-01', 'same', 'run-3') is False
        with pytest.raises(RuntimeError, match='Source changed'):
            claim_manifest(collection, 'yellow:2025-01', 'different', 'run-4')
    finally:
        collection.drop()
        client.close()
