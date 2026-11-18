"""
test_mongo_client.py — Pruebas del cliente MongoDB y la lógica de cuarentena.

pymongo solo está disponible dentro del contenedor Docker. Si no está instalado,
los tests se omiten automáticamente con un mensaje claro.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

# Omitir todos los tests si pymongo no está disponible (entorno local sin Docker)
pymongo = pytest.importorskip(
    "pymongo",
    reason="pymongo no está instalado. Ejecuta dentro del contenedor Docker o instala: pip install pymongo",
)

import core.storage.mongo_client as _mongo_module
from core.config.settings import settings


class TestGetDatabaseAccessors:
    """Verifica que los accessors de base de datos usen los nombres de DB correctos."""

    def test_get_bronze_db_uses_correct_name(self):
        mock_client = MagicMock()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.get_bronze_db()
            mock_client.__getitem__.assert_called_with(settings.MONGO_DB_BRONZE)

    def test_get_silver_db_uses_correct_name(self):
        mock_client = MagicMock()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.get_silver_db()
            mock_client.__getitem__.assert_called_with(settings.MONGO_DB_SILVER)

    def test_get_gold_db_uses_correct_name(self):
        mock_client = MagicMock()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.get_gold_db()
            mock_client.__getitem__.assert_called_with(settings.MONGO_DB_GOLD)

    def test_get_audit_db_uses_correct_name(self):
        mock_client = MagicMock()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.get_audit_db()
            mock_client.__getitem__.assert_called_with(settings.MONGO_DB_AUDIT)

    def test_db_names_match_settings(self):
        assert settings.MONGO_DB_BRONZE == "tlc_bronze"
        assert settings.MONGO_DB_SILVER == "tlc_silver"
        assert settings.MONGO_DB_GOLD == "tlc_gold"
        assert settings.MONGO_DB_AUDIT == "tlc_audit"


class TestQuarantineRecord:
    """Verifica la inserción de registros rechazados en la colección de cuarentena."""

    def _make_mock_chain(self):
        mock_collection = MagicMock()
        mock_audit_db = MagicMock()
        mock_audit_db.__getitem__.return_value = mock_collection
        mock_client = MagicMock()
        mock_client.__getitem__.return_value = mock_audit_db
        return mock_client, mock_collection

    def test_quarantine_record_inserts_one_document(self):
        mock_client, mock_collection = self._make_mock_chain()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.quarantine_record(
                record={"trip_id": "abc123"},
                run_id="exec-001",
                pipeline="silver_yellow",
                reason="negative fare",
            )
        mock_collection.insert_one.assert_called_once()

    def test_quarantine_record_payload_fields(self):
        mock_client, mock_collection = self._make_mock_chain()
        raw = {"fare_amount": -10.0, "trip_distance": 3.5}
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.quarantine_record(
                record=raw,
                run_id="exec-999",
                pipeline="silver_green",
                reason="negative fare",
            )
        inserted = mock_collection.insert_one.call_args[0][0]
        assert inserted["run_id"] == "exec-999"
        assert inserted["pipeline"] == "silver_green"
        assert inserted["reason"] == "negative fare"
        assert inserted["raw_record"] == raw

    def test_quarantine_record_has_timestamp(self):
        mock_client, mock_collection = self._make_mock_chain()
        with patch.object(_mongo_module, "get_client", return_value=mock_client):
            _mongo_module.quarantine_record(
                record={}, run_id="x", pipeline="silver_fhv", reason="invalid base"
            )
        inserted = mock_collection.insert_one.call_args[0][0]
        assert "quarantined_at" in inserted
        assert isinstance(inserted["quarantined_at"], datetime)
