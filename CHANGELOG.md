# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased] — Test Suite Extension

### Added
- **Suite de pruebas completa** — Cobertura ampliada de la capa core/ y src/transformations/.
  - 	ests/conftest.py: SparkSession compartida a nivel de sesión (scope="session") + datasets sintéticos para Yellow, Green, FHV, HVFHV y zonas de taxi.
  - 	ests/test_settings.py: Pruebas de URIs de MongoDB, patrones de archivos TLC y valores de configuración.
  - 	ests/test_paths.py: Pruebas de generación de rutas locales, URLs de CloudFront y el iterador de targets de descarga.
  - 	ests/test_mongo_client.py: Pruebas de accessors de base de datos y lógica de cuarentena con mocks (pytest.importorskip para entornos sin pymongo).
  - 	ests/test_tlc_rules.py (ampliado): Cobertura completa de YELLOW_RULES, GREEN_RULES, FHV_RULES y HVFHV_RULES. Motor pply_quality_flags y oute_quarantine.
  - 	ests/test_schema_transformations.py: Pruebas de uild_yellow_silver, _safe_col y PAYMENT_TYPE_MAP.
  - 	ests/test_enrichment.py: Pruebas del join broadcast espacial enrich_trip_locations incluyendo manejo de LocationIDs desconocidos.
  - 	ests/test_spark_io.py: Pruebas de utilidades Spark en memoria; escritura a disco marcada con skipif para Windows sin HADOOP_HOME.
  - 	ests/test_dashboard_loaders.py: Pruebas de las funciones de carga del Speed Layer Dashboard con mocks de MongoDB.

### Changed
- pytest.ini: Añadidos markers (slow, unit, integration) y modo --strict-markers.
- equirements-dev.txt: Añadido pytest-mock>=3.12.0.


### Added
- **Phase 2: Kafka Streaming (Kappa Hybrid)**: Introduced real-time streaming for 2026 data.
  - Added `bitnami/kafka:3.7` (KRaft mode) and `kafka-ui` to `docker-compose.yml`.
  - Created `01b_kafka_producer_2026.ipynb` to simulate live data ingestion in micro-batches.
  - Created `02b_silver_stream_yellow.ipynb` using PySpark Structured Streaming (`readStream` + `foreachBatch`) for real-time Bronze-bypass ingestion of Yellow data.
  - Upgraded `spark_utils.py` with `get_spark_streaming()` combining MongoDB and Kafka connectors.
- **Silver Layer Extension**: Support for all TLC vehicle types (Yellow, Green, FHV, HVFHV).
  - Specific quality rules (`FHV_RULES`, `HVFHV_RULES`) for non-medallion vehicles.
  - Dynamic schemas (`build_fhv_silver`, `build_hvfhv_silver`) that fill missing financial data with nulls to maintain a unified nested schema.
- **Gold Layer Star Schema**: Full architectural upgrade to support OLAP and BI tools.
  - Creation of static lookup dimensions (`dim_zone`, `dim_date`, `dim_vehicle`, `dim_vendor`, `dim_rate_code`, `dim_payment_type`).
  - Consolidation of all Silver tables into a single unified `fact_trips` table using foreign keys.
  - Refactored `08_gold_metrics.ipynb` to aggregate over the Star Schema and compute SARIMA forecasts.
  - Created `10_observability_dashboard.ipynb` for real-time pipeline audit visualization.

### Changed
- **Directory Structure Refactoring**: Organized codebase to strictly follow Medallion architecture layers.
  - Notebooks are now nested inside `notebooks/bronze/`, `notebooks/silver/`, `notebooks/gold/`, and `notebooks/analysis/`.
- **Pipeline Orchestration**: Notebooks sequentially renamed from `00` to `09` for clear execution order.

## [0.1.0] - Initial Setup
### Added
- Project structure initialized (core, src, tests, notebooks).
- Custom `ControlManager` for end-to-end pipeline auditing in MongoDB.
- Docker compose stack with MongoDB 7.0 and Jupyter PySpark with Mongo connector.
- Yellow Taxi ingestion pipeline (Bronze and Silver layers).

