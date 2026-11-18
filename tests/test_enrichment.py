"""
test_enrichment.py — Pruebas del enriquecimiento espacial de zonas de taxi.

Verifica el broadcast join con el lookup de zonas, el manejo de
LocationIDs desconocidos (Left Join seguro) y la parametrización de columnas.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


class TestEnrichTripLocations:
    """Pruebas del join espacial enrich_trip_locations."""

    @pytest.fixture(scope="class")
    def yellow_minimal_df(self, spark):
        """DataFrame mínimo de Yellow con PULocationID y DOLocationID conocidos."""
        from pyspark.sql.types import IntegerType, StructField, StructType, TimestampType, DoubleType
        schema = StructType([
            StructField("PULocationID", IntegerType()),
            StructField("DOLocationID", IntegerType()),
            StructField("trip_distance", DoubleType()),
        ])
        data = [(132, 161, 4.5)]  # JFK → Midtown Center
        return spark.createDataFrame(data, schema)

    def test_enrich_adds_pu_borough(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "pu_borough" in enriched.columns

    def test_enrich_adds_pu_zone(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "pu_zone" in enriched.columns

    def test_enrich_adds_do_borough(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "do_borough" in enriched.columns

    def test_enrich_adds_do_zone(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "do_zone" in enriched.columns

    def test_enrich_correct_pu_borough_value(self, yellow_minimal_df, sample_zone_df):
        """LocationID 132 (JFK Airport) debe mapear a Borough=Queens."""
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        row = enriched.select("pu_borough").collect()[0]
        assert row["pu_borough"] == "Queens"

    def test_enrich_correct_do_borough_value(self, yellow_minimal_df, sample_zone_df):
        """LocationID 161 (Midtown Center) debe mapear a Borough=Manhattan."""
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        row = enriched.select("do_borough").collect()[0]
        assert row["do_borough"] == "Manhattan"

    def test_enrich_correct_pu_zone_value(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        row = enriched.select("pu_zone").collect()[0]
        assert row["pu_zone"] == "JFK Airport"

    def test_enrich_correct_do_zone_value(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        row = enriched.select("do_zone").collect()[0]
        assert row["do_zone"] == "Midtown Center"

    def test_enrich_preserves_original_columns(self, yellow_minimal_df, sample_zone_df):
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "PULocationID" in enriched.columns
        assert "DOLocationID" in enriched.columns
        assert "trip_distance" in enriched.columns

    def test_enrich_does_not_add_location_id_columns(self, yellow_minimal_df, sample_zone_df):
        """Los alias internos pu_location_id y do_location_id no deben estar en el resultado."""
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert "pu_location_id" not in enriched.columns
        assert "do_location_id" not in enriched.columns

    def test_enrich_unknown_location_returns_null_not_exception(self, spark, sample_zone_df):
        """Un LocationID que no existe en el lookup debe devolver null (Left Join)."""
        from pyspark.sql.types import IntegerType, DoubleType, StructField, StructType
        from src.transformations.enrichment import enrich_trip_locations

        schema = StructType([
            StructField("PULocationID", IntegerType()),
            StructField("DOLocationID", IntegerType()),
            StructField("trip_distance", DoubleType()),
        ])
        df = spark.createDataFrame([(999, 888, 1.0)], schema)  # IDs desconocidos
        enriched = enrich_trip_locations(df, sample_zone_df)
        row = enriched.select("pu_borough", "do_borough").collect()[0]
        assert row["pu_borough"] is None
        assert row["do_borough"] is None

    def test_enrich_row_count_unchanged(self, yellow_minimal_df, sample_zone_df):
        """El join left no debe duplicar ni perder registros."""
        from src.transformations.enrichment import enrich_trip_locations
        enriched = enrich_trip_locations(yellow_minimal_df, sample_zone_df)
        assert enriched.count() == yellow_minimal_df.count()
