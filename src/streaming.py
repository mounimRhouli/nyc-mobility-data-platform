"""Shared helpers for starting streaming queries."""

def start_query(stream, process_batch, checkpoint_path, trigger_interval):
    """Start and return a checkpointed foreachBatch query."""
    return (stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", str(checkpoint_path))
            .trigger(processingTime=trigger_interval)
            .start())
