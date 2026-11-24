"""
test_schema_transformations.py — Pruebas de la construcción del esquema Silver anidado.

Verifica build_yellow_silver, _safe_col, y el mapa de tipos de pago.
El fixture usa el esquema completo que espera build_yellow_silver, incluyendo
columnas extra, mta_tax, improvement_surcharge y _meta como struct anidado.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


def _field_names(df, struct_col: str) -> set:
    return {f.name for f in df.schema[struct_col].dataType.fields}


# ─── _safe_col ────────────────────────────────────────────────────────────────

class TestSafeCol:
    """Pruebas de la función _safe_col para manejar columnas opcionales."""

    def test_safe_col_existing_column_returns_value(self, spark):
        from src.transformations.schema import _safe_col
        from pyspark.sql.types import StructField, StructType, DoubleType

        schema = StructType([StructField("fare_amount", DoubleType())])
        df = spark.createDataFrame([(12.5,)], schema)
        result_df = df.select(_safe_col(df, "fare_amount", "double").alias("result"))
        assert result_df.collect()[0]["result"] == pytest.approx(12.5)

    def test_safe_col_missing_column_returns_null(self, spark):
        from src.transformations.schema import _safe_col
        from pyspark.sql.types import StructField, StructType, StringType

        schema = StructType([StructField("name", StringType())])
        df = spark.createDataFrame([("test",)], schema)
        result_df = df.select(_safe_col(df, "nonexistent_col", "double").alias("result"))
        assert result_df.collect()[0]["result"] is None

    def test_safe_col_missing_cast_to_correct_type(self, spark):
        from src.transformations.schema import _safe_col
        from pyspark.sql.types import StructField, StructType, StringType, DoubleType

        schema = StructType([StructField("name", StringType())])
        df = spark.createDataFrame([("test",)], schema)
        result_df = df.select(_safe_col(df, "missing_col", "double").alias("result"))
        assert result_df.schema["result"].dataType == DoubleType()


# ─── build_yellow_silver ──────────────────────────────────────────────────────

class TestBuildYellowSilver:
    """Pruebas de la construcción del esquema Silver para Yellow Taxi.

    El fixture incluye TODAS las columnas que usa build_yellow_silver,
    incluyendo: extra, mta_tax, improvement_surcharge y _meta como struct anidado.
    """

    @pytest.fixture(scope="class")
    def yellow_silver_df(self, spark):
        """
        DataFrame Yellow completamente enriquecido y con flags de calidad,
        con el esquema que produce el pipeline real (Bronze enriquecido).
        """
        from pyspark.sql.types import (
            DoubleType, IntegerType, StringType, StructField, StructType,
            TimestampType
        )
        import pyspark.sql.functions as F
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags

        # Esquema completo que sale del pipeline Bronze + enrichment
        schema = StructType([
            StructField("VendorID",               IntegerType()),
            StructField("tpep_pickup_datetime",   TimestampType()),
            StructField("tpep_dropoff_datetime",  TimestampType()),
            StructField("passenger_count",        IntegerType()),
            StructField("trip_distance",          DoubleType()),
            StructField("PULocationID",           IntegerType()),
            StructField("DOLocationID",           IntegerType()),
            StructField("RatecodeID",             IntegerType()),
            StructField("payment_type",           IntegerType()),
            # Financials completos (columnas que build_yellow_silver accede directamente)
            StructField("fare_amount",            DoubleType()),
            StructField("extra",                  DoubleType()),
            StructField("mta_tax",                DoubleType()),
            StructField("tip_amount",             DoubleType()),
            StructField("tolls_amount",           DoubleType()),
            StructField("improvement_surcharge",  DoubleType()),
            StructField("total_amount",           DoubleType()),
            # Zona enriquecida (después de enrich_trip_locations)
            StructField("pu_borough",             StringType()),
            StructField("pu_zone",                StringType()),
            StructField("pu_service_zone",        StringType()),
            StructField("do_borough",             StringType()),
            StructField("do_zone",                StringType()),
            StructField("do_service_zone",        StringType()),
        ])

        pu = datetime(2025, 3, 15, 10, 0, 0)
        do = datetime(2025, 3, 15, 10, 25, 0)
        data = [(
            1, pu, do, 2, 4.5, 142, 230, 1, 1,
            18.5, 0.5, 0.5, 2.0, 1.0, 0.3, 24.0,
            "Manhattan", "Lincoln Square East", "Yellow Zone",
            "Manhattan", "Times Sq/Theatre District", "Yellow Zone",
        )]
        df = spark.createDataFrame(data, schema)

        # Añadir _meta como struct anidado (como lo produce el notebook de Bronze)
        df = df.withColumn("_meta", F.struct(
            F.lit("bronze-run-001").alias("run_id"),
            F.lit("yellow_tripdata_2025-03.parquet").alias("source_file"),
            F.lit(2025).alias("source_year"),
            F.lit(3).alias("source_month"),
        ))

        return apply_quality_flags(df, YELLOW_RULES)

    def test_stream_event_id_survives_silver_transformation(self, yellow_silver_df):
        import pyspark.sql.functions as F
        from src.transformations.schema import build_yellow_silver
        source = yellow_silver_df.withColumn("_event_id", F.lit("event-123"))
        silver = build_yellow_silver(source, "run-001")
        assert silver.select("_id").first()["_id"] == "event-123"

    def test_build_yellow_silver_has_datetimes_struct(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert "datetimes" in silver.columns

    def test_build_yellow_silver_datetimes_fields(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        fields = _field_names(silver, "datetimes")
        assert {"pickup", "dropoff", "duration_minutes"}.issubset(fields)

    def test_build_yellow_silver_has_locations_struct(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert "locations" in silver.columns

    def test_build_yellow_silver_has_financials_struct(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert "financials" in silver.columns

    def test_build_yellow_silver_financials_has_fare(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        fin_fields = _field_names(silver, "financials")
        assert "fare_amount" in fin_fields
        assert "total_amount" in fin_fields
        assert "tip_amount" in fin_fields

    def test_build_yellow_silver_has_meta_struct(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert "_meta" in silver.columns

    def test_build_yellow_silver_meta_has_run_id(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        meta = silver.select("_meta").collect()[0]["_meta"]
        assert meta["run_id"] == "run-001"

    def test_build_yellow_silver_meta_vehicle_type_is_yellow(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        meta = silver.select("_meta").collect()[0]["_meta"]
        assert meta["vehicle_type"] == "yellow"

    def test_build_yellow_silver_duration_minutes_positive(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        row = silver.select("datetimes").collect()[0]["datetimes"]
        assert row["duration_minutes"] > 0

    def test_build_yellow_silver_returns_one_row(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert silver.count() == 1

    def test_build_yellow_silver_has_quality_flags(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        assert "quality_flags" in silver.columns

    def test_build_yellow_silver_bronze_lineage_propagated(self, yellow_silver_df):
        from src.transformations.schema import build_yellow_silver
        silver = build_yellow_silver(yellow_silver_df, "run-001")
        meta = silver.select("_meta").collect()[0]["_meta"]
        assert meta["bronze_run_id"] == "bronze-run-001"


# ─── Payment Type Map ─────────────────────────────────────────────────────────

class TestPaymentTypeMap:
    """Pruebas del mapa de tipos de pago."""

    def test_payment_type_map_has_6_entries(self):
        from src.transformations.schema import PAYMENT_TYPE_MAP
        assert len(PAYMENT_TYPE_MAP) == 6

    def test_payment_type_1_is_credit_card(self):
        from src.transformations.schema import PAYMENT_TYPE_MAP
        assert PAYMENT_TYPE_MAP[1] == "Credit Card"

    def test_payment_type_2_is_cash(self):
        from src.transformations.schema import PAYMENT_TYPE_MAP
        assert PAYMENT_TYPE_MAP[2] == "Cash"

    def test_payment_type_keys_are_valid_range(self):
        from src.transformations.schema import PAYMENT_TYPE_MAP
        assert set(PAYMENT_TYPE_MAP.keys()) == {1, 2, 3, 4, 5, 6}


def test_fhv_rules_then_normalization_preserve_valid_trips(sample_fhv_raw_df):
    from src.transformations.schema import normalize_fhv_fields
    from src.transformations.tlc_rules import FHV_RULES, apply_quality_flags, route_quarantine
    valid, rejected = route_quarantine(apply_quality_flags(sample_fhv_raw_df, FHV_RULES))
    normalized = normalize_fhv_fields(valid)
    assert normalized.count() == 1
    assert rejected.count() == 3
    assert {'dropoff_datetime', 'PULocationID', 'DOLocationID'}.issubset(normalized.columns)
