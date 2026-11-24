"""Idempotent storage for versioned trip anomaly predictions."""
import hashlib
from pymongo import ReplaceOne


def prediction_id(model_version, source_id):
    if not model_version or not source_id:
        raise ValueError('model version and source id are required')
    return hashlib.sha256(f'{model_version}:{source_id}'.encode('utf-8')).hexdigest()


def replace_predictions(collection, records, model_version):
    operations = []
    for record in records:
        doc = dict(record)
        source_id = doc.get('source_id')
        key = prediction_id(model_version, source_id)
        doc['_id'] = key
        doc['model_version'] = model_version
        operations.append(ReplaceOne({'_id': key}, doc, upsert=True))
    if operations:
        collection.bulk_write(operations, ordered=False)
    return len(operations)
