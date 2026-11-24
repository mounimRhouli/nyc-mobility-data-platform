"""
test_settings.py — Pruebas de la configuración central del proyecto.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


class TestSettingsDefaults:
    def test_mongo_host_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.MONGO_HOST == "mongodb"

    def test_mongo_port_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.MONGO_PORT == 27017

    def test_quality_threshold_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.QUALITY_THRESHOLD == pytest.approx(0.05)

    def test_spark_shuffle_partitions_is_parseable_int(self):
        # El valor puede ser sobreescrito por .env (.env tiene 2000, default es 200)
        from core.config.settings import Settings
        s = Settings()
        assert int(s.SPARK_SHUFFLE_PARTITIONS) > 0

    def test_http_timeout_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.HTTP_TIMEOUT == 300

    def test_max_retries_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.MAX_RETRIES == 3

    def test_backoff_factor_default(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.BACKOFF_FACTOR == pytest.approx(2.0)


class TestMongoURIs:
    def test_mongo_uri_format(self):
        from core.config.settings import Settings
        s = Settings()
        uri = s.mongo_uri()
        assert uri.startswith("mongodb://")
        assert s.MONGO_USER in uri
        assert s.MONGO_PASSWORD in uri
        assert str(s.MONGO_PORT) in uri
        assert "authSource=" in uri

    def test_mongo_uri_auth_source(self):
        from core.config.settings import Settings
        s = Settings()
        assert "authSource=admin" in s.mongo_uri()

    def test_mongo_spark_uri_contains_database_and_collection(self):
        from core.config.settings import Settings
        s = Settings()
        uri = s.mongo_spark_uri("tlc_bronze", "yellow_raw")
        assert "tlc_bronze.yellow_raw" in uri

    def test_mongo_spark_uri_format(self):
        from core.config.settings import Settings
        s = Settings()
        uri = s.mongo_spark_uri("tlc_gold", "fact_trips")
        assert uri.startswith("mongodb://")
        assert "tlc_gold.fact_trips" in uri
        assert "authSource=admin" in uri

    def test_mongo_db_names(self):
        from core.config.settings import Settings
        s = Settings()
        assert s.MONGO_DB_BRONZE == "tlc_bronze"
        assert s.MONGO_DB_SILVER == "tlc_silver"
        assert s.MONGO_DB_GOLD == "tlc_gold"
        assert s.MONGO_DB_AUDIT == "tlc_audit"
        assert s.MONGO_DB_GOLD_STREAM == "tlc_gold_stream"


class TestTLCFilePatterns:
    def test_yellow_pattern_format(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert TLC_FILE_PATTERNS["yellow"].format(year=2025, month=3) == "yellow_tripdata_2025-03.parquet"

    def test_green_pattern_format(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert TLC_FILE_PATTERNS["green"].format(year=2024, month=12) == "green_tripdata_2024-12.parquet"

    def test_fhv_pattern_format(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert TLC_FILE_PATTERNS["fhv"].format(year=2025, month=1) == "fhv_tripdata_2025-01.parquet"

    def test_hvfhv_pattern_format(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert TLC_FILE_PATTERNS["hvfhv"].format(year=2025, month=6) == "fhvhv_tripdata_2025-06.parquet"

    def test_all_vehicle_types_present(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert set(TLC_FILE_PATTERNS.keys()) == {"yellow", "green", "fhv", "hvfhv"}

    def test_pattern_zero_pads_month(self):
        from core.config.settings import TLC_FILE_PATTERNS
        assert "-09." in TLC_FILE_PATTERNS["yellow"].format(year=2025, month=9)


def test_data_dir_can_be_overridden_before_import(tmp_path):
    import os
    import subprocess
    env = dict(os.environ, DATA_DIR=str(tmp_path))
    result = subprocess.run([sys.executable, '-c',
                             'from core.config.settings import settings; print(settings.RAW_DIR)'],
                            env=env, check=True, capture_output=True, text=True)
    assert Path(result.stdout.strip()) == tmp_path / 'raw'


def test_mongo_uri_encodes_special_characters():
    from pymongo.uri_parser import parse_uri
    from core.config.settings import Settings
    settings = Settings(MONGO_USER='name@example', MONGO_PASSWORD='a:b@c/d', MONGO_AUTH_DB='admin')
    for uri in (settings.mongo_uri(), settings.mongo_spark_uri('db', 'coll')):
        parsed = parse_uri(uri)
        assert parsed['username'] == 'name@example'
        assert parsed['password'] == 'a:b@c/d'
