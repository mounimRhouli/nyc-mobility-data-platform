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
