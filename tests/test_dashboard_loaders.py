"""
test_dashboard_loaders.py — Pruebas de los data loaders del dashboard Streamlit.

Verifica que las funciones de carga del Speed Layer manejen colecciones vacías
y documentos válidos sin lanzar excepciones ni devolver tipos incorrectos.
Todas las pruebas usan mocks de MongoDB — no se requiere servicio activo.

Nota: El módulo 1_Lambda_Live.py llama st.set_page_config() a nivel de módulo,
por lo que se extrae y prueba la lógica pura de cada función de carga directamente.
"""
from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


# ─── Implementación de referencia de los loaders (copiada del módulo fuente) ──
# Se reproduce la lógica pura de cada función para aislar los tests del
# runtime de Streamlit (que llama set_page_config al importar).

def _load_demand_pure(db) -> pd.DataFrame:
    docs = list(db["stream_mart_demand"].find({}, {"_id": 0}))
    return pd.DataFrame(docs) if docs else pd.DataFrame()


def _load_financials_pure(db) -> pd.DataFrame:
    docs = list(db["stream_mart_financials"].find({}, {"_id": 0}))
    return pd.DataFrame(docs) if docs else pd.DataFrame()


def _load_anomalies_pure(db, limit=200) -> pd.DataFrame:
    docs = list(db["stream_mart_anomalies"].find(
        {}, {"_id": 0}, sort=[("detected_at", -1)], limit=limit
    ))
    return pd.DataFrame(docs) if docs else pd.DataFrame()


def _load_pipeline_runs_pure(audit_db) -> pd.DataFrame:
    docs = list(audit_db["pipeline_runs"].find(
        {"mode": "streaming_kafka"},
        {"_id": 0, "pipeline_name": 1, "start_time": 1,
         "duration_seconds": 1, "output_summary": 1, "quality_passed": 1},
        sort=[("start_time", -1)],
        limit=100
    ))
    return pd.DataFrame(docs) if docs else pd.DataFrame()


# ─── Helpers de mock ──────────────────────────────────────────────────────────

def _make_mock_db(docs: list) -> MagicMock:
    """Crea un mock de base de datos MongoDB que devuelve los documentos dados."""
    mock_collection = MagicMock()
    mock_collection.find.return_value = docs
    mock_db = MagicMock()
    mock_db.__getitem__.return_value = mock_collection
    return mock_db


# ═══════════════════════════════════════════════════════════════════════════════

class TestLoadDemand:
    """Pruebas de la función load_demand del dashboard."""

    def test_empty_collection_returns_empty_dataframe(self):
        db = _make_mock_db([])
        result = _load_demand_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_populated_collection_returns_dataframe(self):
        docs = [
            {"hour": 10, "vehicle_type": "yellow", "trip_count": 1500},
            {"hour": 11, "vehicle_type": "green",  "trip_count": 300},
        ]
        db = _make_mock_db(docs)
        result = _load_demand_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 2

    def test_populated_df_has_expected_columns(self):
        docs = [{"hour": 10, "vehicle_type": "yellow", "trip_count": 100}]
        db = _make_mock_db(docs)
        result = _load_demand_pure(db)
        assert "hour" in result.columns
        assert "vehicle_type" in result.columns
        assert "trip_count" in result.columns

    def test_returns_dataframe_type_always(self):
        """Siempre debe retornar un DataFrame, nunca None o lista."""
        for docs in [[], [{"hour": 1}]]:
            db = _make_mock_db(docs)
            result = _load_demand_pure(db)
            assert isinstance(result, pd.DataFrame)

    def test_find_called_with_correct_collection(self):
        """Verifica que se consulte la colección correcta."""
        db = _make_mock_db([])
        _load_demand_pure(db)
        db.__getitem__.assert_called_with("stream_mart_demand")


class TestLoadFinancials:
    """Pruebas de la función load_financials del dashboard."""

    def test_empty_collection_returns_empty_dataframe(self):
        db = _make_mock_db([])
        result = _load_financials_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_populated_collection_returns_dataframe(self):
        docs = [{"hour": 10, "avg_fare": 18.5, "total_revenue": 27750.0}]
        db = _make_mock_db(docs)
        result = _load_financials_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 1

    def test_numeric_columns_preserved(self):
        docs = [{"avg_fare": 22.5, "total_revenue": 3375.0}]
        db = _make_mock_db(docs)
        result = _load_financials_pure(db)
        assert result["avg_fare"].iloc[0] == pytest.approx(22.5)
        assert result["total_revenue"].iloc[0] == pytest.approx(3375.0)

    def test_multiple_rows_preserved(self):
        docs = [{"hour": h, "avg_fare": h * 2.0} for h in range(5)]
        db = _make_mock_db(docs)
        result = _load_financials_pure(db)
        assert len(result) == 5

    def test_find_called_with_correct_collection(self):
        db = _make_mock_db([])
        _load_financials_pure(db)
        db.__getitem__.assert_called_with("stream_mart_financials")


class TestLoadAnomalies:
    """Pruebas de la función load_anomalies del dashboard."""

    def test_empty_collection_returns_empty_dataframe(self):
        db = _make_mock_db([])
        result = _load_anomalies_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_populated_collection_returns_dataframe(self):
        docs = [{"detected_at": "2026-01-01", "anomaly_score": -0.45, "vehicle_type": "yellow"}]
        db = _make_mock_db(docs)
        result = _load_anomalies_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert len(result) == 1

    def test_anomaly_score_column_preserved(self):
        docs = [{"anomaly_score": -0.72, "vehicle_type": "green"}]
        db = _make_mock_db(docs)
        result = _load_anomalies_pure(db)
        assert "anomaly_score" in result.columns
        assert result["anomaly_score"].iloc[0] == pytest.approx(-0.72)

    def test_multiple_anomalies_preserved(self):
        docs = [{"anomaly_score": -0.5 - i * 0.1} for i in range(3)]
        db = _make_mock_db(docs)
        result = _load_anomalies_pure(db)
        assert len(result) == 3

    def test_find_called_with_correct_collection(self):
        db = _make_mock_db([])
        _load_anomalies_pure(db)
        db.__getitem__.assert_called_with("stream_mart_anomalies")


class TestLoadPipelineRuns:
    """Pruebas de la función load_pipeline_runs del dashboard."""

    def test_empty_returns_empty_dataframe(self):
        db = _make_mock_db([])
        result = _load_pipeline_runs_pure(db)
        assert isinstance(result, pd.DataFrame)
        assert result.empty

    def test_populated_returns_correct_row_count(self):
        docs = [
            {"pipeline_name": "silver_yellow", "duration_seconds": 45.2},
            {"pipeline_name": "silver_green",  "duration_seconds": 38.7},
        ]
        db = _make_mock_db(docs)
        result = _load_pipeline_runs_pure(db)
        assert len(result) == 2

    def test_pipeline_name_column_preserved(self):
        docs = [{"pipeline_name": "silver_hvfhv", "duration_seconds": 60.0}]
        db = _make_mock_db(docs)
        result = _load_pipeline_runs_pure(db)
        assert "pipeline_name" in result.columns
        assert result["pipeline_name"].iloc[0] == "silver_hvfhv"
