from src.anomaly_store import prediction_id, replace_predictions


class Result:
    pass


class Collection:
    def __init__(self):
        self.docs = {}
    def bulk_write(self, ops, ordered):
        for op in ops:
            self.docs[op._filter['_id']] = op._doc
        return Result()


def test_predictions_replace_on_replay_and_distinguish_model_versions():
    collection = Collection()
    row = {'source_id': 'trip-1', 'is_anomaly': True}
    replace_predictions(collection, [row], 'v1')
    replace_predictions(collection, [row], 'v1')
    assert len(collection.docs) == 1
    replace_predictions(collection, [row], 'v2')
    assert len(collection.docs) == 2
    assert prediction_id('v1', 'trip-1') != prediction_id('v2', 'trip-1')


def test_reclassified_trip_replaces_previous_prediction():
    collection = Collection()
    replace_predictions(collection, [{'source_id': 'trip-1', 'is_anomaly': True}], 'v1')
    replace_predictions(collection, [{'source_id': 'trip-1', 'is_anomaly': False}], 'v1')
    assert list(collection.docs.values())[0]['is_anomaly'] is False
