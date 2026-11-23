"""Tests for atomic download behavior and replay download arguments."""
import importlib.util
from pathlib import Path

import pytest
import requests

from src.downloads import download_file


class Response:
    def __init__(self, chunks, headers=None, error=None):
        self.chunks, self.headers, self.error = chunks, headers or {}, error

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def raise_for_status(self):
        if self.error:
            raise self.error

    def iter_content(self, chunk_size):
        for chunk in self.chunks:
            if isinstance(chunk, Exception):
                raise chunk
            yield chunk


class Session:
    def __init__(self, response):
        self.response = response

    def get(self, *args, **kwargs):
        return self.response


def test_download_saves_complete_file(tmp_path):
    target = tmp_path / 'sub' / 'trips.parquet'
    size = download_file('https://example.test/data', target,
                         Session(Response([b'abc', b'def'], {'Content-Length': '6'})))
    assert size == 6
    assert target.read_bytes() == b'abcdef'
    assert list(target.parent.glob('*.part')) == []


def test_failed_download_preserves_existing_file(tmp_path):
    target = tmp_path / 'trips.parquet'
    target.write_bytes(b'original')
    with pytest.raises(requests.ConnectionError):
        download_file('https://example.test/data', target,
                      Session(Response([b'partial', requests.ConnectionError('broken')])))
    assert target.read_bytes() == b'original'
    assert list(tmp_path.glob('*.part')) == []


def test_incomplete_download_does_not_publish(tmp_path):
    target = tmp_path / 'trips.parquet'
    with pytest.raises(ValueError, match='Incomplete'):
        download_file('https://example.test/data', target,
                      Session(Response([b'abc'], {'Content-Length': '10'})))
    assert not target.exists()
    assert list(tmp_path.glob('*.part')) == []


def test_download_cli_rejects_invalid_month():
    script = Path(__file__).resolve().parents[1] / 'lambda/producer/download_stream_data.py'
    spec = importlib.util.spec_from_file_location('download_stream_data', script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with pytest.raises(SystemExit):
        module.parse_args(['--year', '2025', '--months', '13'])
