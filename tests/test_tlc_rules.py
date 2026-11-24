"""
test_tlc_rules.py — Suite completa de pruebas de reglas de calidad TLC.

Cubre las cuatro familias de reglas:
  - YELLOW_RULES: tpep_* datetimes, distancia, tarifas, zonas, pasajeros
  - GREEN_RULES: lpep_* datetimes, trip_type, año mínimo 2023
  - FHV_RULES: dispatching_base_num, order temporal, zonas con null permitido
  - HVFHV_RULES: licencias hvfhs, request_datetime, driver_pay, zonas

Y el motor de anotación / cuarentena:
  - apply_quality_flags: struct de booleanos por regla + _rejection_reason
  - route_quarantine: separación valid / rejected
  - apply_rules: alias de compatibilidad
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


# ═══════════════════════════════════════════════════════════════
# Helpers
# ═══════════════════════════════════════════════════════════════

def _apply(df, rules):
    """Alias rápido de apply_rules para los tests."""
    from src.transformations.tlc_rules import apply_rules
    return apply_rules(df, rules)


def _valid_count(df, rules):
    valid, _ = _apply(df, rules)
    return valid.count()


def _rejected_count(df, rules):
    _, rejected = _apply(df, rules)
    return rejected.count()


def _rejection_reasons(df, rules):
    _, rejected = _apply(df, rules)
    return [r["_rejection_reason"] for r in rejected.select("_rejection_reason").collect()]


# ═══════════════════════════════════════════════════════════════
# YELLOW RULES
# ═══════════════════════════════════════════════════════════════

class TestYellowRules:
    """Pruebas de reglas de calidad para Yellow Taxi (tpep_*)."""

    def test_exactly_one_valid_record(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        assert _valid_count(sample_yellow_raw_df, YELLOW_RULES) == 1

    def test_four_rejected_records(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        assert _rejected_count(sample_yellow_raw_df, YELLOW_RULES) == 4

    def test_zero_distance_is_rejected(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        reasons = _rejection_reasons(sample_yellow_raw_df, YELLOW_RULES)
        assert any("zero" in r.lower() or "distance" in r.lower() for r in reasons)

    def test_negative_fare_is_rejected(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        reasons = _rejection_reasons(sample_yellow_raw_df, YELLOW_RULES)
        assert any("fare" in r.lower() or "negative" in r.lower() for r in reasons)

    def test_all_rejection_reasons_populated(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        reasons = _rejection_reasons(sample_yellow_raw_df, YELLOW_RULES)
        assert all(r is not None and len(r) > 0 for r in reasons)

    def test_valid_record_has_no_rejection_reason(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        valid, _ = _apply(sample_yellow_raw_df, YELLOW_RULES)
        # El df válido ya no tiene la columna _rejection_reason (la elimina route_quarantine)
        assert "_rejection_reason" not in valid.columns

    def test_valid_record_has_quality_flags(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        valid, _ = _apply(sample_yellow_raw_df, YELLOW_RULES)
        assert "quality_flags" in valid.columns

    def test_rejected_record_has_quality_flags(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        _, rejected = _apply(sample_yellow_raw_df, YELLOW_RULES)
        assert "quality_flags" in rejected.columns

    def test_valid_and_rejected_are_disjoint(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES
        valid, rejected = _apply(sample_yellow_raw_df, YELLOW_RULES)
        total = sample_yellow_raw_df.count()
        assert valid.count() + rejected.count() == total


# ═══════════════════════════════════════════════════════════════
# GREEN RULES
# ═══════════════════════════════════════════════════════════════

class TestGreenRules:
    """Pruebas de reglas específicas de Green Taxi (lpep_*)."""

    def test_exactly_one_valid_record(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES
        assert _valid_count(sample_green_raw_df, GREEN_RULES) == 1

    def test_three_rejected_records(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES
        assert _rejected_count(sample_green_raw_df, GREEN_RULES) == 3

    def test_time_order_rule_rejects_dropoff_before_pickup(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_green_raw_df, GREEN_RULES)
        # El registro con dropoff antes de pickup debe tener valid_time_order_green = False
        bad_time = flagged.filter(
            flagged["lpep_dropoff_datetime"] < flagged["lpep_pickup_datetime"]
        ).select("quality_flags.valid_time_order_green").collect()
        assert len(bad_time) == 1
        assert bad_time[0]["valid_time_order_green"] is False

    def test_invalid_trip_type_is_rejected(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_green_raw_df, GREEN_RULES)
        bad_type = flagged.filter(F.col("trip_type") == 5).select(
            "quality_flags.valid_trip_type_green"
        ).collect()
        assert len(bad_type) == 1
        assert bad_type[0]["valid_trip_type_green"] is False

    def test_old_year_record_is_rejected(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_green_raw_df, GREEN_RULES)
        old_year = flagged.filter(
            F.year("lpep_pickup_datetime") < 2023
        ).select("quality_flags.valid_pickup_year_green").collect()
        assert len(old_year) == 1
        assert old_year[0]["valid_pickup_year_green"] is False

    def test_all_rejection_reasons_populated(self, sample_green_raw_df):
        from src.transformations.tlc_rules import GREEN_RULES
        reasons = _rejection_reasons(sample_green_raw_df, GREEN_RULES)
        assert all(r is not None for r in reasons)


# ═══════════════════════════════════════════════════════════════
# FHV RULES
# ═══════════════════════════════════════════════════════════════

class TestFHVRules:
    """Pruebas de reglas de calidad para FHV (For-Hire Vehicles)."""

    def test_exactly_one_valid_record(self, sample_fhv_raw_df):
        from src.transformations.tlc_rules import FHV_RULES
        assert _valid_count(sample_fhv_raw_df, FHV_RULES) == 1

    def test_three_rejected_records(self, sample_fhv_raw_df):
        from src.transformations.tlc_rules import FHV_RULES
        assert _rejected_count(sample_fhv_raw_df, FHV_RULES) == 3

    def test_invalid_base_num_is_rejected(self, sample_fhv_raw_df):
        from src.transformations.tlc_rules import FHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_fhv_raw_df, FHV_RULES)
        bad_base = flagged.filter(
            ~F.col("dispatching_base_num").startswith("B")
        ).select("quality_flags.valid_dispatching_base").collect()
        assert len(bad_base) == 1
        assert bad_base[0]["valid_dispatching_base"] is False

    def test_time_order_rule_rejects_dropoff_before_pickup(self, sample_fhv_raw_df):
        from src.transformations.tlc_rules import FHV_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_fhv_raw_df, FHV_RULES)
        bad_time = flagged.filter(
            flagged["dropOff_datetime"] < flagged["pickup_datetime"]
        ).select("quality_flags.valid_time_order").collect()
        assert len(bad_time) == 1
        assert bad_time[0]["valid_time_order"] is False

    def test_null_location_id_passes_fhv_zone_rule(self, spark):
        """FHV permite LocationID nulo — null debe pasar la regla de zona."""
        from src.transformations.tlc_rules import FHV_RULES, apply_quality_flags
        from datetime import datetime
        from pyspark.sql.types import (
            IntegerType, StringType, StructField, StructType, TimestampType
        )

        schema = StructType([
            StructField("dispatching_base_num", StringType()),
            StructField("pickup_datetime",      TimestampType()),
            StructField("dropOff_datetime",     TimestampType()),
            StructField("PUlocationID",         IntegerType()),
            StructField("DOlocationID",         IntegerType()),
        ])
        pu = datetime(2025, 1, 1, 10, 0, 0)
        do = datetime(2025, 1, 1, 10, 30, 0)
        df = spark.createDataFrame([("B09876", pu, do, None, None)], schema)
        flagged = apply_quality_flags(df, FHV_RULES)
        row = flagged.select("quality_flags.valid_pickup_zone", "quality_flags.valid_dropoff_zone").collect()[0]
        assert row["valid_pickup_zone"] is True
        assert row["valid_dropoff_zone"] is True

    def test_all_rejection_reasons_populated(self, sample_fhv_raw_df):
        from src.transformations.tlc_rules import FHV_RULES
        reasons = _rejection_reasons(sample_fhv_raw_df, FHV_RULES)
        assert all(r is not None for r in reasons)


# ═══════════════════════════════════════════════════════════════
# HVFHV RULES
# ═══════════════════════════════════════════════════════════════

class TestHVFHVRules:
    """Pruebas de reglas de calidad para HVFHV (Uber, Lyft, etc.)."""

    def test_exactly_one_valid_record(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES
        assert _valid_count(sample_hvfhv_raw_df, HVFHV_RULES) == 1

    def test_four_rejected_records(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES
        assert _rejected_count(sample_hvfhv_raw_df, HVFHV_RULES) == 4

    def test_invalid_license_rejected(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_hvfhv_raw_df, HVFHV_RULES)
        bad_lic = flagged.filter(
            F.col("hvfhs_license_num") == "HV9999"
        ).select("quality_flags.valid_hvfhs_license").collect()
        assert len(bad_lic) == 1
        assert bad_lic[0]["valid_hvfhs_license"] is False

    def test_valid_licenses_accepted(self, sample_hvfhv_raw_df):
        """HV0002, HV0003, HV0004, HV0005 deben pasar la validación."""
        from src.transformations.tlc_rules import HVFHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_hvfhv_raw_df, HVFHV_RULES)
        # Solo HV0003 es completamente válido en el fixture
        valid_lic = flagged.filter(
            F.col("hvfhs_license_num") == "HV0003"
        ).select("quality_flags.valid_hvfhs_license").collect()
        # HV0003 existe dos veces en el fixture — ambas deben pasar la regla de licencia
        assert all(r["valid_hvfhs_license"] is True for r in valid_lic)

    def test_negative_driver_pay_rejected(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_hvfhv_raw_df, HVFHV_RULES)
        bad_pay = flagged.filter(
            F.col("driver_pay") < 0
        ).select("quality_flags.valid_pay").collect()
        assert len(bad_pay) == 1
        assert bad_pay[0]["valid_pay"] is False

    def test_pickup_before_request_rejected(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_hvfhv_raw_df, HVFHV_RULES)
        # El registro con pickup < request_datetime (request = _DROPOFF, pickup = _PICKUP)
        bad_req = flagged.filter(
            F.col("pickup_datetime") < F.col("request_datetime")
        ).select("quality_flags.valid_request_time").collect()
        assert len(bad_req) == 1
        assert bad_req[0]["valid_request_time"] is False

    def test_out_of_range_location_rejected(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES, apply_quality_flags
        import pyspark.sql.functions as F
        flagged = apply_quality_flags(sample_hvfhv_raw_df, HVFHV_RULES)
        bad_loc = flagged.filter(
            (F.col("PULocationID") == 0) | (F.col("DOLocationID") == 300)
        ).select("quality_flags.valid_pickup_zone", "quality_flags.valid_dropoff_zone").collect()
        assert len(bad_loc) == 1
        assert bad_loc[0]["valid_pickup_zone"] is False or bad_loc[0]["valid_dropoff_zone"] is False

    def test_all_rejection_reasons_populated(self, sample_hvfhv_raw_df):
        from src.transformations.tlc_rules import HVFHV_RULES
        reasons = _rejection_reasons(sample_hvfhv_raw_df, HVFHV_RULES)
        assert all(r is not None for r in reasons)


# ═══════════════════════════════════════════════════════════════
# Motor de Flags y Cuarentena
# ═══════════════════════════════════════════════════════════════

class TestQualityFlagsEngine:
    """Pruebas del motor apply_quality_flags y route_quarantine."""

    def test_apply_quality_flags_adds_quality_flags_column(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        assert "quality_flags" in flagged.columns

    def test_apply_quality_flags_adds_is_valid_column(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        assert "is_valid" in flagged.columns

    def test_apply_quality_flags_adds_rejection_reason_column(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        assert "_rejection_reason" in flagged.columns

    def test_quality_flags_struct_has_one_field_per_rule(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        flags_schema_fields = {f.name for f in flagged.schema["quality_flags"].dataType.fields}
        rule_names = {r.name for r in YELLOW_RULES}
        assert rule_names == flags_schema_fields

    def test_route_quarantine_drops_is_valid_from_valid_df(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags, route_quarantine
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        valid, _ = route_quarantine(flagged)
        assert "is_valid" not in valid.columns

    def test_route_quarantine_drops_is_valid_from_rejected_df(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags, route_quarantine
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        _, rejected = route_quarantine(flagged)
        assert "is_valid" not in rejected.columns

    def test_route_quarantine_keeps_rejection_reason_in_rejected(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags, route_quarantine
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        _, rejected = route_quarantine(flagged)
        assert "_rejection_reason" in rejected.columns

    def test_apply_rules_is_compatible_alias(self, sample_yellow_raw_df):
        """apply_rules es un alias de apply_quality_flags + route_quarantine."""
        from src.transformations.tlc_rules import YELLOW_RULES, apply_rules
        valid, rejected = apply_rules(sample_yellow_raw_df, YELLOW_RULES)
        assert valid.count() + rejected.count() == sample_yellow_raw_df.count()

    def test_valid_record_reason_is_none(self, sample_yellow_raw_df):
        from src.transformations.tlc_rules import YELLOW_RULES, apply_quality_flags
        flagged = apply_quality_flags(sample_yellow_raw_df, YELLOW_RULES)
        valid_reason = flagged.filter(flagged["is_valid"]).select("_rejection_reason").collect()
        assert all(r["_rejection_reason"] is None for r in valid_reason)


# ═══════════════════════════════════════════════════════════════
# Compatibilidad y Módulos
# ═══════════════════════════════════════════════════════════════

class TestRuleModules:
    """Verifica importabilidad y alias de compatibilidad."""

    def test_yellow_green_rules_alias_is_yellow_rules(self):
        from src.transformations.tlc_rules import YELLOW_GREEN_RULES, YELLOW_RULES
        assert YELLOW_GREEN_RULES is YELLOW_RULES

    def test_green_rules_is_superset_of_shared_rules(self):
        from src.transformations.tlc_rules import GREEN_RULES, YELLOW_GREEN_SHARED_RULES
        shared_names = {r.name for r in YELLOW_GREEN_SHARED_RULES}
        green_names = {r.name for r in GREEN_RULES}
        assert shared_names.issubset(green_names)

    def test_print_rejection_summary_no_rejections(self, sample_yellow_raw_df, spark):
        """print_rejection_summary no debe lanzar error si no hay rechazos."""
        from src.transformations.tlc_rules import print_rejection_summary
        empty_df = spark.createDataFrame([], sample_yellow_raw_df.schema)
        # No debe lanzar excepción
        print_rejection_summary(empty_df)


def test_quality_reason_records_first_failed_rule(spark):
    from pyspark.sql import functions as F
    from src.transformations.tlc_rules import Rule, apply_quality_flags
    df = spark.createDataFrame([(0,)], ['value'])
    rules = [Rule('first', 'first failure', lambda _: F.lit(False)),
             Rule('second', 'second failure', lambda _: F.lit(False))]
    row = apply_quality_flags(df, rules).select('_rejection_reason', 'quality_flags').first()
    assert row['_rejection_reason'] == 'first failure'
    assert not row['quality_flags']['first']
    assert not row['quality_flags']['second']
