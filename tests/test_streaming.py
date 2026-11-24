from src.streaming import start_query


def test_stream_query_uses_callback_checkpoint_and_trigger():
    class Writer:
        def __init__(self):
            self.settings = {}
        def foreachBatch(self, callback):
            self.settings['callback'] = callback
            return self
        def option(self, name, value):
            self.settings[name] = value
            return self
        def trigger(self, **kwargs):
            self.settings.update(kwargs)
            return self
        def start(self):
            return self.settings
    class Stream:
        writeStream = Writer()
    callback = lambda *_: None
    result = start_query(Stream(), callback, '/tmp/checkpoint', '30 seconds')
    assert result == {'callback': callback, 'checkpointLocation': '/tmp/checkpoint',
                      'processingTime': '30 seconds'}


def test_source_row_identity_survives_replay_at_new_kafka_offset(spark):
    from pyspark.sql import Row
    from src.streaming import with_event_id
    rows = [
        Row(_stream_meta=Row(source_file='yellow_2025.parquet', source_row=7),
            _kafka_topic='yellow', _kafka_partition=0, _kafka_offset=1),
        Row(_stream_meta=Row(source_file='yellow_2025.parquet', source_row=7),
            _kafka_topic='yellow', _kafka_partition=1, _kafka_offset=99),
        Row(_stream_meta=Row(source_file='yellow_2025.parquet', source_row=8),
            _kafka_topic='yellow', _kafka_partition=1, _kafka_offset=100),
    ]
    ids = [r['_event_id'] for r in with_event_id(spark.createDataFrame(rows), 'yellow').collect()]
    assert ids[0] == ids[1]
    assert ids[0] != ids[2]


def test_kafka_batch_waits_for_acknowledgments():
    from src.streaming import send_confirmed_batch
    calls = []
    class Future:
        def get(self, timeout):
            calls.append(timeout)
    class Producer:
        def send(self, **kwargs):
            return Future()
    assert send_confirmed_batch(Producer(), 'topic', 'yellow', [{}, {}]) == 2
    assert calls == [30, 30]


def test_kafka_batch_surfaces_delivery_failure():
    import pytest
    from src.streaming import send_confirmed_batch
    class Future:
        def get(self, timeout):
            raise RuntimeError('delivery failed')
    class Producer:
        def send(self, **kwargs):
            return Future()
    with pytest.raises(RuntimeError, match='delivery failed'):
        send_confirmed_batch(Producer(), 'topic', 'yellow', [{}])


def test_kafka_parse_preserves_topic_for_older_messages(spark):
    from pyspark.sql import Row
    from pyspark.sql.types import StringType, StructField, StructType
    from src.streaming import parse_kafka_data, with_event_id
    batch = spark.createDataFrame([Row(value='{"name":"trip"}', topic='events', partition=2, offset=4)])
    schema = StructType([StructField('name', StringType()),
                         StructField('_stream_meta', StructType([StructField('source_file', StringType()),
                                                                  StructField('source_row', StringType())]))])
    parsed = parse_kafka_data(batch, schema)
    assert parsed.first()['_kafka_topic'] == 'events'
    assert with_event_id(parsed, 'yellow').first()['_event_id'] is not None
