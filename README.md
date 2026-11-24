# NYC Mobility Data Platform

An end-to-end data engineering platform for NYC taxi trips using PySpark, Kafka, MongoDB, Docker, and Streamlit.

This project processes public NYC Taxi and Limousine Commission (TLC) trip records through batch and simulated streaming pipelines. It organizes data into Bronze, Silver, and Gold layers, applies quality rules, records pipeline audits, and supports analytics and dashboards. Historical TLC files are replayed through Kafka to demonstrate streaming; they are not a live taxi feed.

![Architecture](assets/diagram.png)

## Architecture

- **Source:** TLC Parquet trip records and taxi-zone lookup data.
- **Bronze:** raw trip data and ingestion metadata in MongoDB.
- **Silver:** PySpark quality checks, quarantine, normalized schemas, and zone enrichment.
- **Gold:** analytical dimensions, data marts, and quality audit marts.
- **Streaming:** a Kafka producer replays downloaded records; Spark consumers process them into MongoDB, with separate streaming marts and ML inference scripts.
- **Consumption:** Jupyter notebooks, a Streamlit dashboard, and optional MongoDB BI Connector.

See [architecture](docs/architecture.md), [data quality](docs/data_quality.md), [data dictionary](docs/data_dictionary.md), and [streaming instructions](lambda/README.md) for more detail. Some existing documents describe different historical date ranges; check the configuration in each notebook or script before running it.

## Project structure

```text
core/                 Configuration, MongoDB access, and audit framework
src/                  Spark utilities, transformations, and Streamlit dashboard
notebooks/bronze/     Download and raw ingestion
notebooks/silver/     Cleaning and enrichment by vehicle type
notebooks/gold/       Dimensions, marts, and audit marts
notebooks/analysis/   Exploratory analysis and observability
notebooks/ml/         Forecasting, segmentation, and classification experiments
notebooks/quality/    Vehicle-specific profiling and quality analysis
lambda/               Kafka replay producer and streaming consumers
scripts and tests/    See lambda/ for scripts and tests/ for automated tests
docs/                 Architecture, layer, quality, BI, and ML documentation
```

## Run locally

### Prerequisites

- Docker Desktop with Docker Compose and sufficient disk space and memory. The Compose configuration includes resource-intensive Spark services.
- Internet access to download Docker images, Spark dependencies, and TLC data.
- Python and Java if running the tests outside Docker.

From PowerShell, clone this repository and create a local configuration:

```powershell
git clone https://github.com/mounimRhouli/nyc-mobility-data-platform.git
cd nyc-mobility-data-platform
Copy-Item .env.example .env
```

Edit `.env` and set your own MongoDB credentials. The provided defaults and Jupyter token are for local development. The supplied Compose setup exposes services and is not hardened for public deployment.

Start the core services. Streaming, UI, BI, and ML services use optional Compose profiles and can also be started explicitly:

```powershell
docker compose up -d --build mongodb kafka jupyter-pyspark
docker compose ps
```

Open JupyterLab at <http://localhost:8200> (the Compose file currently sets the token to `tlc2025`). MongoDB is mapped to host port `27020`, Spark UI to `4060`, and the Streamlit port to `8501`. Optional UIs can be started with `docker compose --profile ui up -d`; their host ports are `8082` and `8090` respectively. The `streaming`, `ml`, and `bi` profiles are also optional; prepare their data, dimensions, and compatible models before starting them.

### Notebook batch pipeline (legacy)

For a repeatable one-month run, start with the [managed monthly batch](#managed-monthly-batch) below. The original notebooks use broad hard-coded date ranges and append to existing collections; rerunning them can duplicate data. Review their parameters and target databases before execution.

In Jupyter, open the notebooks from the project mount and run them in order:

1. `notebooks/bronze/00_setup_download.ipynb`: select a small date range and vehicle type, then download the data and lookup files.
2. `notebooks/bronze/01_bronze_ingestion.ipynb`: load the raw records.
3. Run the applicable notebooks in `notebooks/silver/` to clean and enrich the selected vehicle types.
4. Run `notebooks/gold/06_gold_dimensions.ipynb`, `07_gold_marts.ipynb`, and `08_gold_audit_marts.ipynb` as applicable.
5. Explore the analysis and quality notebooks, or launch the dashboard:

```powershell
docker compose exec jupyter-pyspark streamlit run src/dashboard/app.py --server.address 0.0.0.0
```

Open <http://localhost:8501>. The **Pipeline quality and health** page shows up to 200 recent audit records and their individual quality checks. The **Historical taxi demand** page filters and aggregates the Gold demand mart by year, vehicle type, and pickup borough. To enable its zone map, download and convert the official TLC zone geometry inside the container:

```powershell
docker compose exec jupyter-pyspark python src/analytics/download_zones.py
```

The converter reads the archive projection and writes WGS84 GeoJSON under `data/raw/lookup`. The map uses public map tiles and requires network access; some TLC IDs have no polygon. Inspect each notebook's configuration and prerequisites before execution; the full dataset is large and notebook stages may depend on previously generated collections.

### Managed monthly batch

For an independently managed one-month path through Bronze, Silver, quarantine, and a demand mart, start the core services and run:

```powershell
docker compose exec jupyter-pyspark python -m src.pipeline.monthly --year 2025 --month 1 --vehicle yellow
```

The command downloads the requested file and taxi-zone lookup if absent. Use `--source` and `--lookup` for existing files inside the container; the source filename must match the TLC naming convention. Supported vehicle arguments are `yellow`, `green`, `fhv`, and `hvfhv`. The managed path has been tested with synthetic fixtures and 1,000-row January 2025 samples for all four vehicle types. Validate the specific period and source schema before relying on a full run; small samples do not establish full-scale performance or data quality.

Outputs are kept separate from the notebook pipeline in `tlc_batch_bronze`, `tlc_batch_silver`, `tlc_batch_gold`, and `tlc_batch_audit`. The Gold output is a demand-count mart, not all the original Gold marts. The dashboard can select the managed Gold and audit datasets. Processing uses a fixed New York Spark session timezone; check your source timestamps and daylight-saving behavior for your analysis.

A MongoDB manifest claims each vehicle/month and records a signature of the source, lookup, and pipeline format. Completed matching runs are skipped, and failed runs with unchanged inputs can be retried using deterministic row IDs. A changed source or lookup is refused and needs a reviewed rebuild in a separate namespace. A process killed while marked RUNNING requires operator review before recovery. Writes across collections are not transactional, so partial outputs may be visible during a run or failure. The row identity step uses a distributed shuffle and may be costly on large files; completed manifests also do not detect later manual deletion of output data.

To run selected vehicles for a specific month, or to prepare a command for an external scheduler:

```powershell
docker compose exec jupyter-pyspark python -m src.pipeline.schedule --year 2025 --month 1 --vehicle yellow green
# Omit year and month to attempt the month two months before the current date.
docker compose exec jupyter-pyspark python -m src.pipeline.schedule --vehicle yellow --lag-months 2
```

The wrapper retries failed vehicle commands once by default and returns a nonzero status if any still fail. TLC availability can vary; a lag is a scheduling assumption, not a guarantee that the file is available.

An **optional** scheduler service checks hourly and starts the managed batch after day 15 at 04:00 UTC by default, for the month two months earlier and Yellow Taxi only. Configure `BATCH_SCHEDULE_DAY` (1?28), `BATCH_SCHEDULE_HOUR_UTC`, `BATCH_LAG_MONTHS`, and `BATCH_VEHICLES` in `.env`, then explicitly enable it:

```powershell
docker compose --profile batch up -d batch-scheduler
```

It retries failed months on later checks and uses the manifest to avoid repeating completed inputs. It only targets the current lagged month; use the explicit month command for backfills. Review data volumes and resource requirements before enabling it. A killed run left in RUNNING state requires operator review.

### Simulated streaming

Download a specific set of source files before starting the replay. Set `TLC_STREAM_YEAR` in `.env`, then download the matching source files. For example, for 2026:

```powershell
docker compose exec jupyter-pyspark python lambda/producer/download_stream_data.py --year 2026 --months 1 --vehicles yellow
```

The downloader skips existing files; add `--overwrite` to replace them after a successful download. It exits with a nonzero status if a requested file cannot be downloaded.

See [lambda/README.md](lambda/README.md) for the replay producer and individual consumers. Set `TLC_STREAM_YEAR` in `.env` to select the source year. The services require downloaded files, Kafka, MongoDB, and appropriate Spark dependencies. They simulate real-time events from historical files. Start individual services only after preparing their input data, for example:

```powershell
docker compose up -d lambda-silver-yellow lambda-simulator
```

Review the service commands and producer settings before running: the simulator handles multiple vehicle types by default. Streaming Gold needs the zone dimension. ML inference requires a model trained on the exact per-trip feature contract in the inference script; the existing anomaly notebook trains a zone-aggregate model and is not compatible. The service rejects incompatible or unnamed feature contracts. Inference rescans the selected year and replaces predictions by source and model identity. It is resource-intensive and does not remove predictions for deleted source records.

## Tests

```powershell
python -m pip install -r requirements.txt -r requirements-dev.txt
python -m pytest
```

Spark tests require a compatible Java and PySpark installation. CI also runs MongoDB integration tests against a temporary service. The manually triggered GitHub Actions workflow additionally starts Kafka and runs a synthetic replay and Gold restart test. To run these locally, start MongoDB, set `RUN_MONGO_INTEGRATION=1`, and set `MONGO_*` and `TEST_MONGO_URI` for the test instance. The integration tests create and drop randomly named test collections. The optional replay test also creates a random Kafka topic and test databases, then removes them. Set `RUN_STREAM_E2E=1` only in an isolated Linux/container environment with Kafka and MongoDB available. `DATA_DIR` can override the repository data directory; explicit environment variables take precedence over `.env`. See [pytest.ini](pytest.ini) for markers.

## Reconcile batch and replay counts

Once both marts have been populated from the same source period and vehicle, compare hourly pickup-zone trip counts:

```powershell
python src/analytics/reconcile_demand.py --year 2025 --month 1 --vehicle yellow --output reconciliation.csv
```

The report contains differing groups and exits with status 1 when differences are found. It requires rows on both sides and refuses to overwrite the report. Compare equivalent source data and scope; a partially replayed month, existing duplicate data, or differences in processing can legitimately produce mismatches. This report checks trip counts only, not financials or individual records.

## Local read-only API

With MongoDB running and the Gold demand mart populated, start the local development API from the project root:

```powershell
python -m src.api.server
```

Visit `http://127.0.0.1:8088/health` or query `http://127.0.0.1:8088/v1/demand?year=2025&vehicle=yellow&borough=Manhattan`. The demand endpoint returns monthly/hourly counts for one year, vehicle type, and borough. Set `API_PORT` to change its port. It binds only to localhost and has no authentication; it is not configured for public deployment.

`GET /v1/zones` returns up to 300 records from the Gold `dim_zone` collection, when that dimension has been populated. `GET /v1/quality/runs?limit=20` returns recent audit runs (limit 1?100). Set `MONGO_DB_GOLD` and `MONGO_DB_AUDIT` to select the databases; for the managed monthly pipeline use its configured batch database names. Empty collections return an empty list. Invalid parameters return HTTP 400 and database failures return HTTP 503.

## Forecast baseline

Evaluate a weekly seasonal baseline on an hourly CSV containing `timestamp` and `trips` columns:

```powershell
python src/analytics/evaluate_forecast.py hourly_demand.csv --test-start 2025-10-01T00:00:00
```

Use one consistent time basis (prefer UTC), one row per hour, and include at least seven days before the holdout. The report gives mean absolute error and coverage. It is a rolling evaluation: once a holdout hour has occurred, its observed value can be used to predict an hour one week later. Add `--compare-sarima` to fit a SARIMA model before the cutoff and compare its fixed-origin holdout MAE with a fixed-origin weekly baseline. The comparison requires a continuous hourly series with at least 168 training hours and reports whether optimization converged. Add `--rolling-windows 4 --horizon-hours 24 --step-hours 24` for rolling-origin holdouts; each model uses only data available before its forecast origin. Fitting multiple windows can be slow and results are not proof of future performance. The **Forecast evaluation** dashboard can also upload an hourly CSV, show observed and weekly baseline values, and optionally run the fixed-origin SARIMA comparison.

## Train a trip-level anomaly model

The existing zone-level model is not compatible with trip-level streaming inference. To train a separate model, prepare a CSV with `timestamp`, `fare_amount`, `trip_distance`, `duration_min`, `tip_amount`, `total_amount`, and `passenger_count`. Timestamps should be UTC; missing numeric values are filled with zero, matching the current inference behavior.

```powershell
python src/analytics/train_trip_anomaly.py trips.csv --train-until 2025-10-01T00:00:00Z --output-dir data/models/trip-v1
```

The output directory must be new. It contains a model, scaler, and metadata with the source checksum, feature order, cutoff, library version, and holdout anomaly rate. Anomaly rate is a descriptive metric, not proof of accuracy or fraud. To use these files in Compose, set `ML_MODELS_DIR=/home/jovyan/work/data/models/trip-v1` in `.env`. Only load model files from sources you trust. Inference rescans the selected year in bounded driver batches and replaces predictions by source and model identity. This is expensive at scale, retains older model versions and deleted source records, and is not a transactional snapshot. The **Model monitoring** dashboard shows the latest per-feature missingness and mean shift relative to the training scaler. A shift of three training scaler units is a heuristic review signal, not a validated drift test or automatic retraining trigger.

## Optional weather enrichment

Export an hourly Gold demand series for one borough and vehicle. Set `MONGO_DB_GOLD=tlc_batch_gold` in the process environment to use the managed batch mart; the default is `tlc_gold`.

```powershell
python src/analytics/export_hourly_demand.py --year 2025 --month 1 --vehicle yellow --borough Manhattan --output hourly_demand.csv
```

New York daylight-saving transitions can make a local hour ambiguous or nonexistent. The exporter refuses to guess; `--skip-ambiguous` explicitly omits those hours and reports how many were skipped. Missing hours are not filled with zero. The forecast comparison requires a continuous series, so inspect gaps before using the export.

Download hourly precipitation estimates for the Central Park area from the [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api):

```powershell
python src/analytics/download_weather.py --start 2025-01-01 --end 2025-01-31 --output weather.csv
python src/analytics/join_weather.py hourly_demand.csv weather.csv demand_weather.csv
python src/analytics/report_precipitation.py demand_weather.csv
```

The downloader records source, requested and returned grid coordinates, units, dates, and download time in a metadata file. API precipitation describes the preceding hour; the downloader shifts its timestamp to the start of that interval in UTC. It represents total precipitation, which may include snow, not rain alone. Open-Meteo historical data includes modeled reanalysis; a single grid cell does not represent every borough.

The demand CSV needs `timestamp` and `trips`; both inputs must have timezone-aware hourly timestamps. The join reports coverage, leaves missing weather blank, and refuses to overwrite its output. The report compares wet and dry demand within matching New York weekday/hour groups, then averages those group differences equally. It is descriptive, does not adjust for every confounder, and does not establish causation. Weather data: [Open-Meteo](https://open-meteo.com/), [CC BY 4.0 attribution](https://open-meteo.com/en/license); timestamps are shifted as described above. Check the [API terms](https://open-meteo.com/en/terms) for commercial use and rate limits.

## Data and provenance

Trip records and lookup data come from the [NYC TLC Trip Record Data page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Check the source's current data dictionaries, availability, and terms when using the data.

Maintained as **mounimRhouli/nyc-mobility-data-platform**. Copyright and licensing information is available in [LICENSE](LICENSE).
