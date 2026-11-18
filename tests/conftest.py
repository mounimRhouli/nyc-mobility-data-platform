"""
conftest.py — Fixtures centralizados para la suite de pruebas de NYC TLC Data Lake.

Provee:
- Una SparkSession en memoria compartida a nivel de sesión (scope="session")
  con UI deshabilitada para maximizar la velocidad.
- DataFrames sintéticos con registros válidos e inválidos para cada tipo
  de vehículo: Yellow, Green, FHV y HVFHV.
- Fixture de lookup de zonas de taxi de NYC.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

import pytest

# Añadir la raíz del proyecto al sys.path
sys.path.insert(0, str(Path(__file__).parent.parent))


# ─── SparkSession Compartida ──────────────────────────────────────────────────


@pytest.fixture(scope="session")
def spark():
    """
    SparkSession ligera en modo local para toda la sesión de tests.

    Configurada con:
    - 1 executor thread (local[1]) para reproducibilidad
    - UI deshabilitada
    - 1 shuffle partition para tests que involucran joins/groupBy
    - Modo caseSensitive = true (igual que producción)
    """
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .appName("TLC_Test_Suite")
        .master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ─── Timestamps de muestra ────────────────────────────────────────────────────

_PICKUP = datetime(2025, 3, 15, 10, 0, 0)
_DROPOFF = datetime(2025, 3, 15, 10, 25, 0)
_BEFORE_PICKUP = datetime(2025, 3, 15, 9, 0, 0)   # Inválido: anterior al pickup


# ─── Fixtures Yellow Taxi ─────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def sample_yellow_raw_df(spark):
    """
    DataFrame Yellow Taxi con 1 registro válido y 4 registros con errores
    conocidos para probar reglas de calidad.

    Errores presentes:
    - Distancia cero
    - Tarifa negativa
    - Dropoff antes de pickup
    - LocationID fuera de rango [1, 265]
    """
    from pyspark.sql.types import (
        DoubleType, IntegerType, StructField, StructType, TimestampType
    )

    schema = StructType([
        StructField("VendorID",               IntegerType()),
        StructField("tpep_pickup_datetime",   TimestampType()),
        StructField("tpep_dropoff_datetime",  TimestampType()),
        StructField("passenger_count",        IntegerType()),
        StructField("trip_distance",          DoubleType()),
        StructField("PULocationID",           IntegerType()),
        StructField("DOLocationID",           IntegerType()),
        StructField("fare_amount",            DoubleType()),
        StructField("total_amount",           DoubleType()),
        StructField("RatecodeID",             IntegerType()),
        StructField("payment_type",           IntegerType()),
    ])

    data = [
        # Válido
        (1, _PICKUP, _DROPOFF, 2, 5.2, 142, 230, 18.5, 24.0, 1, 1),
        # Inválido: distancia cero
        (1, _PICKUP, _DROPOFF, 1, 0.0, 100, 200, 10.0, 12.0, 1, 1),
        # Inválido: tarifa negativa
        (1, _PICKUP, _DROPOFF, 1, 3.0, 50, 60, -5.0, -5.0, 1, 1),
        # Inválido: dropoff antes de pickup
        (1, _PICKUP, _BEFORE_PICKUP, 1, 2.0, 75, 80, 8.0, 10.0, 1, 1),
        # Inválido: LocationID fuera de rango
        (1, _PICKUP, _DROPOFF, 1, 1.0, 0, 266, 5.0, 6.0, 1, 1),
    ]
    return spark.createDataFrame(data, schema)


# ─── Fixtures Green Taxi ──────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def sample_green_raw_df(spark):
    """
    DataFrame Green Taxi con 1 registro válido y 3 inválidos.

    Errores presentes:
    - Dropoff antes de pickup (campo lpep_*)
    - trip_type inválido (valor 5, solo 1 o 2 son válidos)
    - Año de pickup anterior a 2023
    """
    from pyspark.sql.types import (
        DoubleType, IntegerType, StructField, StructType, TimestampType
    )

    schema = StructType([
        StructField("VendorID",              IntegerType()),
        StructField("lpep_pickup_datetime",  TimestampType()),
        StructField("lpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count",       IntegerType()),
        StructField("trip_distance",         DoubleType()),
        StructField("PULocationID",          IntegerType()),
        StructField("DOLocationID",          IntegerType()),
        StructField("fare_amount",           DoubleType()),
        StructField("total_amount",          DoubleType()),
        StructField("RatecodeID",            IntegerType()),
        StructField("payment_type",          IntegerType()),
        StructField("trip_type",             IntegerType()),
    ])

    old_pickup = datetime(2019, 6, 1, 8, 0, 0)
    old_dropoff = datetime(2019, 6, 1, 8, 30, 0)

    data = [
        # Válido
        (2, _PICKUP, _DROPOFF, 1, 3.7, 74, 75, 12.0, 15.0, 1, 1, 1),
        # Inválido: dropoff antes de pickup
        (2, _PICKUP, _BEFORE_PICKUP, 1, 2.0, 42, 43, 9.0, 11.0, 1, 1, 2),
        # Inválido: trip_type fuera de [1, 2]
        (2, _PICKUP, _DROPOFF, 1, 1.5, 90, 91, 7.0, 8.5, 1, 1, 5),
        # Inválido: año anterior a 2023
        (2, old_pickup, old_dropoff, 1, 4.0, 130, 131, 14.0, 17.0, 1, 1, 1),
    ]
    return spark.createDataFrame(data, schema)


# ─── Fixtures FHV ────────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def sample_fhv_raw_df(spark):
    """
    DataFrame FHV con 1 registro válido y 3 inválidos.

    Errores presentes:
    - Dropoff antes de pickup
    - dispatching_base_num no empieza con 'B'
    - LocationID fuera de rango (no null y fuera de [1, 265])
    """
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

    data = [
        # Válido
        ("B02617", _PICKUP, _DROPOFF, 132, 161),
        # Inválido: dropoff antes de pickup
        ("B02617", _PICKUP, _BEFORE_PICKUP, 100, 200),
        # Inválido: base num no empieza con 'B'
        ("X99999", _PICKUP, _DROPOFF, 50, 60),
        # Inválido: LocationID fuera de rango
        ("B01234", _PICKUP, _DROPOFF, 0, 300),
    ]
    return spark.createDataFrame(data, schema)


# ─── Fixtures HVFHV ───────────────────────────────────────────────────────────


@pytest.fixture(scope="session")
def sample_hvfhv_raw_df(spark):
    """
    DataFrame HVFHV (Uber/Lyft) con 1 registro válido y 4 inválidos.

    Errores presentes:
    - Licencia HVFHV inválida
    - pickup_datetime anterior a request_datetime
    - driver_pay negativo
    - LocationID fuera de rango [1, 265]
    """
    from pyspark.sql.types import (
        DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
    )

    schema = StructType([
        StructField("hvfhs_license_num",    StringType()),
        StructField("dispatching_base_num", StringType()),
        StructField("request_datetime",     TimestampType()),
        StructField("pickup_datetime",      TimestampType()),
        StructField("dropoff_datetime",     TimestampType()),
        StructField("PULocationID",         IntegerType()),
        StructField("DOLocationID",         IntegerType()),
        StructField("base_passenger_fare",  DoubleType()),
        StructField("driver_pay",           DoubleType()),
    ])

    _REQUEST = datetime(2025, 3, 15, 9, 55, 0)

    data = [
        # Válido: Uber (HV0003), request antes de pickup
        ("HV0003", "B02764", _REQUEST, _PICKUP, _DROPOFF, 132, 161, 22.0, 17.0),
        # Inválido: licencia no reconocida
        ("HV9999", "B02764", _REQUEST, _PICKUP, _DROPOFF, 132, 161, 18.0, 14.0),
        # Inválido: pickup antes del request (request = _DROPOFF, pickup = _PICKUP < _DROPOFF)
        ("HV0003", "B02764", _DROPOFF, _PICKUP, _DROPOFF, 80, 90, 15.0, 12.0),
        # Inválido: driver_pay negativo
        ("HV0005", "B02764", _REQUEST, _PICKUP, _DROPOFF, 50, 60, 10.0, -5.0),
        # Inválido: LocationID fuera de rango
        ("HV0004", "B02764", _REQUEST, _PICKUP, _DROPOFF, 0, 300, 12.0, 9.0),
    ]
    return spark.createDataFrame(data, schema)


# ─── Fixture: Taxi Zone Lookup ────────────────────────────────────────────────


@pytest.fixture(scope="session")
def sample_zone_df(spark):
    """
    DataFrame de lookup de zonas de taxi de NYC.
    Simula el CSV taxi_zone_lookup.csv con un subconjunto representativo de zonas.
    """
    from pyspark.sql.types import (
        IntegerType, StringType, StructField, StructType
    )

    schema = StructType([
        StructField("LocationID",    IntegerType()),
        StructField("Borough",       StringType()),
        StructField("Zone",          StringType()),
        StructField("service_zone",  StringType()),
    ])

    data = [
        (132, "Queens",    "JFK Airport",             "Airports"),
        (161, "Manhattan", "Midtown Center",           "Yellow Zone"),
        (74,  "Brooklyn",  "East Flatbush/Farragut",   "Boro Zone"),
        (75,  "Brooklyn",  "East Flatbush/Remsen",     "Boro Zone"),
        (142, "Manhattan", "Lincoln Square East",      "Yellow Zone"),
        (230, "Manhattan", "Times Sq/Theatre District","Yellow Zone"),
    ]
    return spark.createDataFrame(data, schema)
