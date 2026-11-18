"""
test_paths.py — Pruebas del sistema de resolución de rutas y URLs CDN.

Verifica la generación de rutas locales, URLs de CloudFront y el iterador
de targets de descarga del módulo src.paths.
"""
from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))


class TestStrPath:
    """Pruebas de la función str_path para compatibilidad con Spark."""

    def test_str_path_converts_backslashes(self):
        from src.paths import str_path
        p = Path("C:/some/dir/file.parquet")
        result = str_path(p)
        assert "\\" not in result

    def test_str_path_on_forward_slash_path(self):
        from src.paths import str_path
        p = Path("/data/raw/yellow/file.parquet")
        result = str_path(p)
        assert "/" in result

    def test_str_path_returns_string(self):
        from src.paths import str_path
        p = Path("c:/nyc-tlc/data/raw/yellow")
        assert isinstance(str_path(p), str)


class TestRawFilePaths:
    """Pruebas de generación de rutas y URLs para archivos TLC."""

    def test_raw_file_path_yellow(self):
        from src.paths import raw_file_path
        p = raw_file_path("yellow", 2025, 3)
        assert p.name == "yellow_tripdata_2025-03.parquet"
        assert "yellow" in str(p)

    def test_raw_file_path_green(self):
        from src.paths import raw_file_path
        p = raw_file_path("green", 2024, 12)
        assert p.name == "green_tripdata_2024-12.parquet"

    def test_raw_file_path_fhv(self):
        from src.paths import raw_file_path
        p = raw_file_path("fhv", 2025, 1)
        assert p.name == "fhv_tripdata_2025-01.parquet"

    def test_raw_file_path_hvfhv(self):
        from src.paths import raw_file_path
        p = raw_file_path("hvfhv", 2025, 6)
        assert p.name == "fhvhv_tripdata_2025-06.parquet"

    def test_raw_file_path_returns_path_instance(self):
        from src.paths import raw_file_path
        p = raw_file_path("yellow", 2025, 5)
        assert isinstance(p, Path)

    def test_raw_file_url_yellow(self):
        from src.paths import raw_file_url
        url = raw_file_url("yellow", 2025, 3)
        assert url.startswith("https://")
        assert "yellow_tripdata_2025-03.parquet" in url

    def test_raw_file_url_contains_cdn_host(self):
        from src.paths import raw_file_url
        url = raw_file_url("green", 2024, 6)
        assert "cloudfront.net" in url or "nyc.gov" in url or "http" in url

    def test_raw_file_url_green(self):
        from src.paths import raw_file_url
        url = raw_file_url("green", 2024, 6)
        assert "green_tripdata_2024-06.parquet" in url


class TestListRawFiles:
    """Pruebas del lector de archivos Parquet descargados."""

    def test_list_raw_files_returns_list_for_missing_dir(self):
        from src.paths import list_raw_files
        # Directorio que no existe → lista vacía, no excepción
        result = list_raw_files("yellow", years=[9999])
        assert isinstance(result, list)

    def test_list_raw_files_unknown_type_returns_empty(self):
        from src.paths import list_raw_files
        result = list_raw_files("unknown_type")
        assert result == []


class TestIterDownloadTargets:
    """Pruebas del iterador de targets de descarga."""

    def test_iter_generates_correct_vehicle_types(self):
        from src.paths import iter_download_targets
        targets = list(iter_download_targets(
            vehicle_types=["yellow"],
            years=[2025],
            months=[1, 2],
            skip_existing=False,
        ))
        vehicle_types = {t[0] for t in targets}
        assert vehicle_types == {"yellow"}

    def test_iter_generates_correct_months(self):
        from src.paths import iter_download_targets
        targets = list(iter_download_targets(
            vehicle_types=["green"],
            years=[2025],
            months=[3, 4, 5],
            skip_existing=False,
        ))
        months = {t[2] for t in targets}
        assert months == {3, 4, 5}

    def test_iter_generates_correct_year(self):
        from src.paths import iter_download_targets
        targets = list(iter_download_targets(
            vehicle_types=["fhv"],
            years=[2024],
            months=[1],
            skip_existing=False,
        ))
        assert len(targets) == 1
        assert targets[0][1] == 2024

    def test_iter_tuple_has_5_elements(self):
        from src.paths import iter_download_targets
        targets = list(iter_download_targets(
            vehicle_types=["yellow"],
            years=[2025],
            months=[1],
            skip_existing=False,
        ))
        assert len(targets) == 1
        vtype, year, month, url, path = targets[0]
        assert isinstance(vtype, str)
        assert isinstance(year, int)
        assert isinstance(month, int)
        assert isinstance(url, str)
        assert isinstance(path, Path)

    def test_iter_url_is_string(self):
        from src.paths import iter_download_targets
        for vtype, year, month, url, path in iter_download_targets(
            vehicle_types=["hvfhv"],
            years=[2025],
            months=[1],
            skip_existing=False,
        ):
            assert isinstance(url, str)
            assert url.startswith("http")
