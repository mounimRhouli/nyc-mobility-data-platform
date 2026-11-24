# TLC Lambda Architecture

This directory contains the **Speed Layer** of the NYC TLC Data Lakehouse, implemented entirely in pure Python.

While the historical batch processing (the Medallion Architecture for 2019–2025 data) resides in `/notebooks` and `/src`, this folder contains the real-time processing pipelines for the configured replay stream.

## Structure

### `producer/`
- **`download_stream_data.py`**: A helper script to selectively download the selected year and vehicle types.
- **`kafka_simulator.py`**: Reads local Parquet files for the configured year and publishes them as JSON streams to Kafka topics (`tlc-yellow-2026`, etc.) to simulate live taxi trips.

### `speed_layer/`
- **`silver_stream_*.py`**: Four PySpark Structured Streaming consumers (one for each vehicle type). They subscribe to the Kafka topics, apply the same data quality rules as the batch Bronze layer, and stream valid records into the `tlc_silver` MongoDB database.
- **`gold_stream_marts.py`**: A PySpark micro-batch polling script that reads newly arrived validated records from `tlc_silver` and performs *Upsert* operations into `tlc_gold_stream`. It periodically recomputes demand and financial KPIs from the yearly Silver snapshot and replaces matching Gold records. This demo approach can be expensive and does not remove groups deleted from Silver; a restart or replay eventually recomputes existing groups, but readers may see partial updates while a poll is in progress.
- **`ml_stream_inference.py`**: A PySpark micro-batch script that applies pre-trained Machine Learning models (Isolation Forest for anomaly detection) on the incoming stream. It writes versioned predictions to `tlc_gold_stream`; dashboard anomaly views filter for flagged predictions.

## How to Run the Lambda Architecture

To see the real-time pipeline and dashboard in action:

1. **Start the Producer (Simulator)**
   By default, it uses a ThreadPool to simulate all 4 vehicle types (`yellow`, `green`, `fhv`, `hvfhv`) concurrently:
   ```bash
   python lambda/producer/kafka_simulator.py
   ```
   *(To test a single type, you can pass it as an argument: `python lambda/producer/kafka_simulator.py yellow`)*
2. **Start the Silver Consumers** (You can run these in separate terminals)
   ```bash
   python lambda/speed_layer/silver_stream_yellow.py
   python lambda/speed_layer/silver_stream_green.py
   ```
3. **Start the Gold & ML Speed Layers**
   ```bash
   python lambda/speed_layer/gold_stream_marts.py
   python lambda/speed_layer/ml_stream_inference.py
   ```
4. **Launch the Dashboard**
   ```bash
   streamlit run src/dashboard/app.py
   ```
   *Navigate to the **Lambda Live (2026)** page to see the real-time charts auto-updating every 10 seconds!*

## Resetting the Demo

If you want to run the demonstration multiple times, you can easily wipe all 2026 live data (from both Kafka and MongoDB) back to zero without affecting your historical Batch Layer data (2019-2025).

Run the cleanup utility from inside the Jupyter container:
```bash
python lambda/cleanup_2026_stream.py
```
After running it, your Lambda Live dashboard will drop back to zero live records, ready for a fresh start.


## Replay identity and limitations

The producer assigns a row number within each source file. Consumers use the vehicle type, file name and row number as a stable event identifier; older messages without row numbers fall back to Kafka topic, partition and offset. Silver and quarantine writes use MongoDB replacement upserts by `_id`. The same file must retain the same row order and contents: revised files need a versioned identity or a controlled rebuild. Resetting or recreating Kafka topics can reuse offsets for older-format events.

The Gold snapshot job is a demo, not a transactional or incremental materialization: it scans the year on each poll, does not remove groups deleted from Silver, and the two output collections can temporarily reflect different polls. Its behavior for restart, concurrent ingestion, and existing pre-change data must be verified on the target deployment. The inference job requires a separately trained compatible per-trip model; the existing zone-level model is incompatible. It rescans the selected year in bounded batches and replaces predictions by source and model identity. Old model versions and predictions for deleted source records are retained, and scans are not transactional snapshots.

## Configuring the replay year

Set `TLC_STREAM_YEAR` in `.env` before starting the replay services; it defaults to 2026. Download the same year with `download_stream_data.py --year YEAR`. The default topic names and checkpoint paths include the selected year. Optional `KAFKA_TOPIC_YELLOW`, `KAFKA_TOPIC_GREEN`, `KAFKA_TOPIC_FHV`, and `KAFKA_TOPIC_HVFHV` values override topic names. Recreate the services after changing configuration. The cleanup script is still hard-coded to 2026; do not use it to reset other years.
