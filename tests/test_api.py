import json
import threading
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import urlopen

from src.api.server import make_handler


class Cursor(list):
    def sort(self, *args):
        return self
    def limit(self, value):
        return Cursor(self[:value])


class Collection:
    def find(self, query, projection):
        return Cursor([{'zone_id': 1, 'status': 'SUCCESS'}])
    def aggregate(self, pipeline, allowDiskUse):
        assert pipeline[0]['$match']['year'] == 2025
        return [{'month': 1, 'hour': 9, 'borough': 'Queens', 'trips': 10}]


class Client:
    class Admin:
        def command(self, name):
            assert name == 'ping'
    admin = Admin()
    def __getitem__(self, name):
        return Collection() if name in ('mart_demand_volume', 'dim_zone', 'pipeline_runs') else self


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
        with urlopen(base + '/v1/zones') as response:
            assert json.load(response)['data'][0]['zone_id'] == 1
        with urlopen(base + '/v1/quality/runs?limit=1') as response:
            assert json.load(response)['data'][0]['status'] == 'SUCCESS'
        try:
            urlopen(base + '/v1/quality/runs?limit=101')
        except HTTPError as exc:
            assert exc.code == 400
        else:
            raise AssertionError('invalid limit was accepted')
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
