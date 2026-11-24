"""
Auto-generated from 01_kafka_producer.ipynb
"""
import sys
sys.path.insert(0, "/home/jovyan/work")

import os
from pathlib import Path
from core.config.settings import settings
from src.replay_config import stream_year, topic_for
from src.streaming import send_confirmed_batch
import concurrent.futures

# -- Kafka configuration -------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

# -- Producer tuning -----------------------------------------------------------
BATCH_SIZE      = 500     # records per Kafka send batch
DELAY_SECONDS   = 0.3     # pause between batches (visual streaming effect)
MAX_RECORDS     = None    # None = send all; set an int to cap for quick demos
YEAR_2026       = stream_year()

VEHICLES = ["yellow", "green", "fhv", "hvfhv"]
VEHICLE_TYPE = os.getenv("TLC_REPLAY_VEHICLE", "all").lower()
if len(sys.argv) > 1:
    VEHICLE_TYPE = sys.argv[1].lower()
    
# -- Select topic by vehicle type ----------------------------------------------
topic_map = {vehicle: topic_for(vehicle, YEAR_2026) for vehicle in VEHICLES}

target_vehicles = VEHICLES if VEHICLE_TYPE == "all" else [VEHICLE_TYPE]

print(f"Kafka bootstrap : {KAFKA_BOOTSTRAP}")
print(f"Target vehicles : {target_vehicles}")
print(f"Batch size      : {BATCH_SIZE:,} records")
print(f"Delay           : {DELAY_SECONDS}s between batches")
print(f"Max records     : {MAX_RECORDS if MAX_RECORDS is not None else 'All'}")

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import pandas as pd
import json
import time
import datetime

admin_client = KafkaAdminClient(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    client_id="tlc_admin",
    request_timeout_ms=10_000,
)

# Create topics for all target vehicles
for vt in target_vehicles:
    topic_name = topic_map[vt]
    topic_config = NewTopic(name=topic_name, num_partitions=4, replication_factor=1)
    try:
        admin_client.create_topics([topic_config], validate_only=False)
        print(f"? Topic '{topic_name}' created")
    except TopicAlreadyExistsError:
        print(f"? Topic '{topic_name}' already exists")
    except Exception as e:
        print(f" Topic creation warning for {topic_name}: {e}")
admin_client.close()

def json_default(obj):
    if isinstance(obj, (pd.Timestamp, datetime.datetime, datetime.date)):
        return obj.isoformat()
    if hasattr(obj, "item"):
        return obj.item()
    raise TypeError(f"Type {type(obj)} not serialisable")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v, default=json_default).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
    acks="all",
    retries=3,
    batch_size=16_384,
    linger_ms=50,
    compression_type="gzip",
    max_request_size=10_485_760,
    request_timeout_ms=30_000,
)
print(f"? KafkaProducer connected to {KAFKA_BOOTSTRAP}")

def stream_vehicle(vt):
    topic = topic_map[vt]
    raw_dir = settings.RAW_DIR / vt
    file_prefix = "fhvhv" if vt == "hvfhv" else vt
    files_2026 = sorted(raw_dir.glob(f"{file_prefix}_tripdata_{YEAR_2026}-*.parquet"))
    
    if not files_2026:
        raise FileNotFoundError(f"No {YEAR_2026} Parquet files for {vt} in {raw_dir}")

    total_sent = 0
    total_errors = 0
    stream_start = time.time()
    
    for parquet_file in files_2026:
        df = pd.read_parquet(parquet_file)
        if MAX_RECORDS is not None:
            df = df.head(MAX_RECORDS)
            
        records = df.to_dict(orient="records")
        batch_num = 0
        
        for i in range(0, len(records), BATCH_SIZE):
            batch = records[i : i + BATCH_SIZE]
            batch_num += 1
            
            for row_offset, record in enumerate(batch, start=i):
                record["_stream_meta"] = {
                    "produced_at":  datetime.datetime.utcnow().isoformat(),
                    "source_file":  parquet_file.name,
                    "source_row":   row_offset,
                    "vehicle_type": vt,
                    "batch_id":     batch_num,
                }
            # Only count messages confirmed by Kafka. A failed batch stops the
            # producer; stable source identities make reruns safe for Silver.
            total_sent += send_confirmed_batch(producer, topic, vt, batch)

            elapsed = time.time() - stream_start
            rec_per_s = total_sent / elapsed if elapsed > 0 else 0
            
            # Solo imprimimos progreso cada ciertos batches para no saturar consola si hay multiples hilos
            if batch_num % 10 == 0:
                print(f"[{vt.upper()}] Sent: {total_sent:>8,} | {rec_per_s:,.0f} rec/s")
                
            time.sleep(DELAY_SECONDS)
            
    print(f"[{vt.upper()}] COMPLETED. Sent {total_sent:,} records to {topic}.")
    return total_sent, total_errors

# Stream concurrently if multiple vehicles
if __name__ == "__main__":
    global_start = time.time()
    
    failed = False
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(target_vehicles)) as executor:
        futures = {executor.submit(stream_vehicle, vt): vt for vt in target_vehicles}
        for future in concurrent.futures.as_completed(futures):
            vt = futures[future]
            try:
                sent, errors = future.result()
            except Exception as exc:
                failed = True
                print(f"[{vt.upper()}] generated an exception: {exc}", file=sys.stderr)

    elapsed_total = time.time() - global_start
    print(f"\n{'=' * 60}")
    print(f"REPLAY {'FAILED' if failed else 'COMPLETE'} ({elapsed_total:.1f}s)")
    print(f"{'=' * 60}")
    
    producer.flush(timeout=30)
    producer.close()
    if failed:
        raise SystemExit(1)

