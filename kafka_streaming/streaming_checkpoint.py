"""Streaming progress checkpoints (``streaming_generation_checkpoint`` audit table).

One RUNNING row is appended per micro-batch (batch sequence, events in
batch, cumulative events, per-type counts) plus a final COMPLETED marker on
graceful shutdown - the same honest audit trail the CDC flow keeps in
``cdc_generation_checkpoint``. Resume state is read back from this table:
the simulated topic files are write-once, so a restarted producer continues
at the next batch sequence instead of overwriting history.
"""
from __future__ import annotations

import json
import logging
from typing import Any, Dict, List

from pyspark.sql import functions as F

from common.audit_logger import utcnow
from common.id_generator import event_id

logger = logging.getLogger(__name__)


class StreamingCheckpoint:
    """Appends micro-batch progress rows to streaming_generation_checkpoint."""

    def __init__(self, spark, storage, config):
        self.spark = spark
        self.storage = storage
        self.config = config
        self.table = storage.audit_table("streaming_generation_checkpoint")
        self.schema = storage.schema_for("streaming_generation_checkpoint")

    def _append(
        self,
        batch_seq: int,
        events_in_batch: int,
        cumulative_events: int,
        last_batch_counts: Dict[str, int],
        status: str,
    ) -> Dict[str, Any]:
        row = {
            "checkpoint_id": event_id(),
            "batch_sequence": int(batch_seq),
            "events_in_batch": int(events_in_batch),
            "cumulative_events": int(cumulative_events),
            "last_batch_counts": json.dumps(last_batch_counts or {}, sort_keys=True),
            "last_successful_write": utcnow(),
            "generation_status": status,
            "updated_at": utcnow(),
        }
        (
            self.spark.createDataFrame([row], schema=self.schema)
            .write.mode("append")
            .saveAsTable(self.table)
        )
        return row

    def record(
        self, batch_seq: int, events_in_batch: int, cumulative_events: int, last_batch_counts: Dict[str, int]
    ) -> Dict[str, Any]:
        """Append one RUNNING progress row for a completed micro-batch."""
        return self._append(batch_seq, events_in_batch, cumulative_events, last_batch_counts, "RUNNING")

    def complete(
        self, batch_seq: int, events_in_batch: int, cumulative_events: int, last_batch_counts: Dict[str, int]
    ) -> Dict[str, Any]:
        """Append the terminal COMPLETED marker for the streaming session."""
        return self._append(batch_seq, events_in_batch, cumulative_events, last_batch_counts, "COMPLETED")

    def last(self) -> Dict[str, Any]:
        """Latest checkpoint row by updated_at; empty dict when none exist."""
        frame = self.spark.table(self.table)
        if frame.isEmpty():
            return {}
        return frame.orderBy(F.col("updated_at").desc()).first().asDict()

    def history(self) -> List[Dict[str, Any]]:
        """All checkpoint rows in batch order."""
        return [
            row.asDict()
            for row in self.spark.table(self.table).orderBy("batch_sequence", "updated_at").collect()
        ]
