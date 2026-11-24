"""Shared helpers for starting streaming queries."""

def start_query(stream, process_batch, checkpoint_path, trigger_interval):
    """Start and return a checkpointed foreachBatch query."""
    return (stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", str(checkpoint_path))
            .trigger(processingTime=trigger_interval)
            .start())


def with_event_id(df, vehicle_type):
    """Use stable source position, or Kafka position for older messages."""
    from pyspark.sql import functions as F
    source_id = F.sha2(F.concat_ws("|", F.lit(vehicle_type),
                                   F.col("_stream_meta.source_file"),
                                   F.col("_stream_meta.source_row").cast("string")), 256)
    kafka_id = F.sha2(F.concat_ws("|", F.col("_kafka_topic"),
                                  F.col("_kafka_partition").cast("string"),
                                  F.col("_kafka_offset").cast("string")), 256)
    return df.withColumn("_event_id", F.when(
        F.col("_stream_meta.source_file").isNotNull() &
        F.col("_stream_meta.source_row").isNotNull(), source_id).otherwise(kafka_id))


def send_confirmed_batch(producer, topic, vehicle, records, timeout=30):
    """Wait for Kafka acknowledgments; propagate send or delivery failures."""
    futures = [producer.send(topic=topic, key=vehicle, value=record) for record in records]
    for future in futures:
        future.get(timeout=timeout)
    return len(futures)


def parse_kafka_data(batch_df, schema):
    """Parse the payload while preserving Kafka coordinates for fallback identity."""
    from pyspark.sql import functions as F
    return (batch_df.select(
        F.from_json(F.col("value").cast("string"), schema).alias("data"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
    ).select("data.*", "_kafka_topic", "_kafka_partition", "_kafka_offset"))
