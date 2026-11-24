import json
import threading
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import urlopen

from src.api.server import make_handler


class Collection:
    def aggregate(self, pipeline, allowDiskUse):
        assert pipeline[0]['$match']['year'] == 2025
        return [{'month': 1, 'hour': 9, 'borough': 'Queens', 'trips': 10}]


class Client:
    class Admin:
        def command(self, name):
            assert name == 'ping'
    admin = Admin()
    def __getitem__(self, name):
        return self if name != 'mart_demand_volume' else Collection()


def test_http_api_health_validation_and_demand():
    server = ThreadingHTTPServer(('127.0.0.1', 0), make_handler(Client()))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f'http://127.0.0.1:{server.server_port}'
    try:
        with urlopen(base + '/health') as response:
            assert json.load(response) == {'status': 'ok'}
        with urlopen(base + '/v1/demand?year=2025&vehicle=yellow&borough=Queens') as response:
            assert json.load(response)['data'][0]['trips'] == 10
        try:
            urlopen(base + '/v1/demand?year=2025&vehicle=bad&borough=Queens')
        except HTTPError as exc:
            assert exc.code == 400
        else:
            raise AssertionError('invalid vehicle was accepted')
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
