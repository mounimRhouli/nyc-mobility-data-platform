"""Local read-only HTTP API for demand aggregates.

This development server binds to localhost by default and has no authentication.
Do not expose it publicly without an authenticated production server.
"""
from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from pymongo import MongoClient
from src.dashboard.demand import demand_pipeline
from src.replay_config import VEHICLES


def parse_query(query):
    """Validate a single year, vehicle and borough filter."""
    params = parse_qs(query, keep_blank_values=True)
    if set(params) != {'year', 'vehicle', 'borough'} or any(len(v) != 1 for v in params.values()):
        raise ValueError('Provide one year, vehicle and borough parameter')
    try:
        year = int(params['year'][0])
    except ValueError as exc:
        raise ValueError('year must be an integer') from exc
    vehicle, borough = params['vehicle'][0], params['borough'][0].strip()
    if not 2009 <= year <= 9999 or vehicle not in VEHICLES or not 1 <= len(borough) <= 80:
        raise ValueError('Invalid year, vehicle or borough')
    return year, vehicle, borough


def make_handler(client):
    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, data):
            body = json.dumps(data, default=str).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = urlparse(self.path)
            if path.path == '/health':
                try:
                    client.admin.command('ping')
                except Exception:
                    return self.respond(503, {'status': 'unavailable'})
                return self.respond(200, {'status': 'ok'})
            if path.path == '/v1/zones':
                if path.query:
                    return self.respond(400, {'error': 'No query parameters are supported'})
                try:
                    db = client[os.getenv('MONGO_DB_GOLD', 'tlc_gold')]
                    rows = list(db['dim_zone'].find({}, {'_id': 0, 'zone_id': 1, 'zone_name': 1,
                                                         'borough': 1}).sort('zone_id', 1).limit(300))
                except Exception:
                    return self.respond(503, {'error': 'Zone data unavailable'})
                return self.respond(200, {'data': rows})
            if path.path == '/v1/quality/runs':
                params = parse_qs(path.query, keep_blank_values=True)
                try:
                    if set(params) - {'limit'} or any(len(values) != 1 for values in params.values()):
                        raise ValueError
                    limit = int(params.get('limit', ['20'])[0])
                    if not 1 <= limit <= 100:
                        raise ValueError
                except ValueError:
                    return self.respond(400, {'error': 'limit must be an integer from 1 to 100'})
                try:
                    db = client[os.getenv('MONGO_DB_AUDIT', 'tlc_audit')]
                    fields = {'_id': 0, 'execution_id': 1, 'pipeline_name': 1, 'status': 1,
                              'start_time': 1, 'duration_seconds': 1, 'output_summary': 1}
                    rows = list(db['pipeline_runs'].find({}, fields).sort('start_time', -1).limit(limit))
                except Exception:
                    return self.respond(503, {'error': 'Audit data unavailable'})
                return self.respond(200, {'data': rows})
            if path.path != '/v1/demand':
                return self.respond(404, {'error': 'Not found'})
            try:
                year, vehicle, borough = parse_query(path.query)
            except ValueError as exc:
                return self.respond(400, {'error': str(exc)})
            try:
                db = client[os.getenv('MONGO_DB_GOLD', 'tlc_gold')]
                rows = list(db['mart_demand_volume'].aggregate(
                    demand_pipeline(year, [vehicle], [borough]), allowDiskUse=True))
            except Exception:
                return self.respond(503, {'error': 'Demand data unavailable'})
            return self.respond(200, {'year': year, 'vehicle': vehicle, 'borough': borough, 'data': rows})

    return Handler


def main():
    client = MongoClient(host=os.getenv('MONGO_HOST', 'localhost'),
                         port=int(os.getenv('MONGO_PORT', '27020')),
                         username=os.getenv('MONGO_USER', 'admin'),
                         password=os.getenv('MONGO_PASSWORD', 'password123'),
                         authSource=os.getenv('MONGO_AUTH_DB', 'admin'),
                         serverSelectionTimeoutMS=3000)
    server = ThreadingHTTPServer(('127.0.0.1', int(os.getenv('API_PORT', '8088'))), make_handler(client))
    print(f'Local demand API listening on http://127.0.0.1:{server.server_port}')
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        client.close()


if __name__ == '__main__':
    main()
