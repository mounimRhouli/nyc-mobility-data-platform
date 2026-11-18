"""
test_spark_io.py — Pruebas de las utilidades de I/O de PySpark.

Los tests de escritura a disco requieren winutils.exe en Windows (HADOOP_HOME).
Se omiten automáticamente cuando el entorno no los soporta.
Los tests de lectura y transformación en memoria siempre se ejecutan.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

# ─── Condición de skip para Windows sin HADOOP_HOME ──────────────────────────

_HADOOP_AVAILABLE = (
    os.getenv("HADOOP_HOME") is not None
    or sys.platform != "win32"
)
_skip_no_hadoop = pytest.mark.skipif(
    not _HADOOP_AVAILABLE,
    reason="write_parquet requiere HADOOP_HOME en Windows (winutils.exe). "
           "Establece HADOOP_HOME o ejecuta en Linux/macOS/Docker.",
)


# ─── Tests en memoria (siempre disponibles) ───────────────────────────────────

class TestSparkUtilsMemory:
    """Pruebas de utilidades de Spark que no requieren I/O en disco."""

    @pytest.fixture(scope="class")
    def simple_df(self, spark):
        from pyspark.sql.types import (
            DoubleType, IntegerType, StringType, StructField, StructType
        )
        schema = StructType([
            StructField("id",       IntegerType()),
            StructField("category", StringType()),
            StructField("amount",   DoubleType()),
        ])
        data = [
            (1, "yellow", 18.5),
            (2, "green",  12.0),
            (3, "yellow", 22.3),
            (4, "fhv",     8.0),
        ]
        return spark.createDataFrame(data, schema)

    def test_spark_session_is_active(self, spark):
        assert spark is not None
        assert spark.sparkContext is not None

    def test_createDataFrame_from_list(self, simple_df):
        assert simple_df.count() == 4

    def test_dataframe_has_correct_columns(self, simple_df):
        assert set(simple_df.columns) == {"id", "category", "amount"}

    def test_filter_operation(self, simple_df):
        import pyspark.sql.functions as F
        yellow = simple_df.filter(F.col("category") == "yellow")
        assert yellow.count() == 2

    def test_groupBy_count(self, simple_df):
        counts = simple_df.groupBy("category").count().collect()
        categories = {row["category"] for row in counts}
        assert "yellow" in categories
        assert "green" in categories


# ─── Tests de I/O en disco (requieren HADOOP_HOME en Windows) ────────────────

class TestWriteReadParquet:
    """Pruebas de round-trip: write_parquet → read_parquet."""

    @pytest.fixture(scope="class")
    def simple_df(self, spark):
        from pyspark.sql.types import (
            DoubleType, IntegerType, StringType, StructField, StructType
        )
        schema = StructType([
            StructField("id",       IntegerType()),
            StructField("category", StringType()),
            StructField("amount",   DoubleType()),
        ])
        data = [(1, "yellow", 18.5), (2, "green", 12.0), (3, "yellow", 22.3), (4, "fhv", 8.0)]
        return spark.createDataFrame(data, schema)

    @_skip_no_hadoop
    def test_write_parquet_returns_row_count(self, simple_df, tmp_path):
        from src.spark_utils import write_parquet
        n = write_parquet(simple_df, str(tmp_path / "output"), mode="overwrite")
        assert n == simple_df.count()

    @_skip_no_hadoop
    def test_read_parquet_after_write_returns_same_count(self, simple_df, tmp_path, spark):
        from src.spark_utils import write_parquet, read_parquet
        out = str(tmp_path / "round_trip")
        write_parquet(simple_df, out, mode="overwrite")
        result = read_parquet(spark, out)
        assert result.count() == simple_df.count()

    @_skip_no_hadoop
    def test_read_parquet_preserves_column_names(self, simple_df, tmp_path, spark):
        from src.spark_utils import write_parquet, read_parquet
        out = str(tmp_path / "cols_test")
        write_parquet(simple_df, out, mode="overwrite")
        result = read_parquet(spark, out)
        assert set(result.columns) == set(simple_df.columns)

    @_skip_no_hadoop
    def test_write_parquet_with_coalesce(self, simple_df, tmp_path):
        from src.spark_utils import write_parquet
        n = write_parquet(simple_df, str(tmp_path / "coalesced"), mode="overwrite", coalesce_to=1)
        assert n == 4

    @_skip_no_hadoop
    def test_write_parquet_overwrite_mode(self, simple_df, tmp_path, spark):
        from src.spark_utils import write_parquet, read_parquet
        out = str(tmp_path / "overwrite_test")
        write_parquet(simple_df, out, mode="overwrite")
        write_parquet(simple_df, out, mode="overwrite")
        result = read_parquet(spark, out)
        assert result.count() == simple_df.count()

    @_skip_no_hadoop
    def test_read_parquet_single_file(self, simple_df, tmp_path, spark):
        from src.spark_utils import write_parquet, read_parquet
        out = str(tmp_path / "single_file")
        write_parquet(simple_df, out, mode="overwrite", coalesce_to=1)
        parquet_files = list(Path(out).glob("*.parquet"))
        assert len(parquet_files) >= 1
        result = read_parquet(spark, str(parquet_files[0]))
        assert result.count() == simple_df.count()
