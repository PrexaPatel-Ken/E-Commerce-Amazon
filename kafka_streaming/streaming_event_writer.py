"""Simulated Kafka transport: topic writer + Structured Streaming consumer.

SIMULATION HONESTY: there is no real Kafka. ``StreamingEventWriter`` (the
producer side) serializes each micro-batch of events to one atomic JSONL
file in the UC volume topic directory; ``StreamingEventConsumer`` runs serverless-safe
AvailableNow Structured Streaming passes that pick up newly appearing
topic files and append routed rows into the four ``source_*_events`` Delta
tables (one pass per consumer poll interval, driven by the producer loop). In production the same event shapes would travel over a real event
bus (Kafka/Kinesis) with service-side producers and a connector-based
consumer; only the transport is simulated here. Topic files are write-once
and never modified, mirroring Kafka topic immutability.
"""
from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, List

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common.audit_logger import utcnow

logger = logging.getLogger(__name__)

# event_type -> source_*_events table key (consumer routing table)
EVENT_ROUTES = {
    "order": "orders_events",
    "transaction": "transactions_events",
    "wishlist": "wishlist_events",
    "shipment": "shipments_events",
}

_META_COLUMNS = ("ingestion_timestamp", "processing_timestamp", "generation_batch_id")


class StreamingEventWriter:
    """Writes micro-batches to the simulated topic (one atomic JSONL file each).

    Batch files are staged in a sibling staging directory and atomically
    renamed into the topic directory, so the streaming file source only ever
    sees complete files.
    """

    def __init__(self, storage, config):
        self.storage = storage
        self.topic_dir = storage.topic_path()  # requires ensure_volume() beforehand
        self.staging_dir = self.topic_dir.rstrip("/") + "_staging"
        os.makedirs(self.topic_dir, exist_ok=True)
        os.makedirs(self.staging_dir, exist_ok=True)
        self.resume_enabled = bool(config["streaming"].get("enable_streaming_resume", True))

    def batch_file(self, batch_seq: int) -> str:
        return os.path.join(self.topic_dir, f"batch_{batch_seq:06d}.jsonl")

    def batch_written(self, batch_seq: int) -> bool:
        return os.path.exists(self.batch_file(batch_seq))

    def write_batch(self, batch_seq: int, rows: List[Dict[str, Any]]) -> int:
        """Serialize one micro-batch; returns the number of events written."""
        target = self.batch_file(batch_seq)
        staged = os.path.join(self.staging_dir, f"batch_{batch_seq:06d}.jsonl.tmp")
        with open(staged, "w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row, default=str) + "\n")
        os.replace(staged, target)  # atomic visibility in the topic directory
        return len(rows)

    def topic_stats(self) -> Dict[str, int]:
        """Count of topic batch files and leftover staged files (read-only)."""
        files = [f for f in os.listdir(self.topic_dir) if f.endswith(".jsonl")]
        staged = [f for f in os.listdir(self.staging_dir) if f.endswith(".tmp")]
        return {"topic_files": len(files), "staged_files": len(staged)}


class StreamingEventConsumer:
    """AvailableNow Structured Streaming ingestion from the simulated topic.

    Reads the topic directory with a union (superset) schema of all four
    event shapes, routes each row by ``event_type`` into its source table
    inside ``foreachBatch``, and adds ingestion metadata columns - new
    events land in the Delta source tables within one poll pass.
    ``processingTime`` triggers are not supported on serverless compute, so
    the producer loop drives ingestion by calling ``run_once()`` (an
    ``availableNow``-triggered query) every ``poll_interval_seconds``.
    """

    def __init__(self, spark, storage, config):
        self.spark = spark
        self.storage = storage
        stream_cfg = config["streaming"]
        self.poll_interval_seconds = int(stream_cfg["consumer_trigger_interval_seconds"])
        self.checkpoint_dir = storage.volume_path(str(stream_cfg["consumer_checkpoint_location"]))
        self.query_name = "ecommerce_event_consumer"
        self.query = None

    def union_schema(self) -> StructType:
        """Superset of all routed event schemas plus the event_type key."""
        seen: Dict[str, Any] = {}
        for table_key in EVENT_ROUTES.values():
            schema = self.storage.schema_for(self.storage.source_base(table_key))
            for field in schema.fields:
                if field.name in _META_COLUMNS:
                    continue
                seen.setdefault(field.name, field.dataType)
        fields = [StructField(name, dtype, True) for name, dtype in seen.items()]
        fields.append(StructField("event_type", StringType(), True))
        return StructType(fields)

    def _route_batch(self, df: DataFrame, batch_id: int) -> None:
        """Split one streaming batch by event_type and append to each table."""
        ingested_at = utcnow()
        generation_batch_id = f"streaming-{int(batch_id):06d}"
        for event_type, table_key in EVENT_ROUTES.items():
            part = df.filter(F.col("event_type") == event_type).drop("event_type")
            if part.isEmpty():
                continue
            schema = self.storage.schema_for(self.storage.source_base(table_key))
            columns = [f.name for f in schema.fields if f.name not in _META_COLUMNS]
            (
                part.select(
                    *columns,
                    F.lit(ingested_at).alias("ingestion_timestamp"),
                    F.lit(ingested_at).alias("processing_timestamp"),
                    F.lit(generation_batch_id).alias("generation_batch_id"),
                )
                .write.mode("append")
                .saveAsTable(self.storage.source_table(table_key))
            )
        written = df.filter(F.col("event_type").isNotNull()).count()
        if written:
            logger.info("Consumer batch %d ingested %d events", batch_id, written)

    def run_once(self):
        """Run one AvailableNow pass over pending topic files (serverless-safe).

        ``processingTime`` triggers are rejected on serverless compute
        ([INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED]), so instead of one
        long-running query the producer loop calls this method every
        ``poll_interval_seconds``: each pass starts a Structured Streaming
        query with ``trigger(availableNow=True)``, which processes every
        topic file not yet covered by the streaming checkpoint and
        terminates on its own when done.
        """
        if self.query is not None and self.query.isActive:
            self.query.awaitTermination()  # never two queries on one checkpoint
        for active in self.spark.streams.active:
            if active.name == self.query_name:
                logger.info("Stopping previous consumer query '%s'", active.name)
                active.stop()
        reader = (
            self.spark.readStream.schema(self.union_schema())
            .option("maxFilesPerTrigger", 100)
            .json(self.storage.topic_path())
        )
        self.query = (
            reader.writeStream.foreachBatch(self._route_batch)
            .option("checkpointLocation", self.checkpoint_dir)
            .trigger(availableNow=True)
            .queryName(self.query_name)
            .start()
        )
        self.query.awaitTermination()
        logger.info("Consumer pass complete (checkpoint=%s)", self.checkpoint_dir)
        return self.query

    def stop(self) -> None:
        """Stop the consumer query gracefully (no data loss; checkpoint kept)."""
        if self.query is not None and self.query.isActive:
            self.query.stop()
        self.query = None
