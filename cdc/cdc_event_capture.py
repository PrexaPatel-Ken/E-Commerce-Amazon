"""CDC generation checkpoint capture.

Appends one row per completed micro-batch to the ``cdc_generation_checkpoint``
Delta table (audit schema) so CDC generation progress is queryable in SQL.
This complements the JSON restart checkpoint used by the generic engine:
the JSON checkpoint drives RESUME behavior; this table records OBSERVED
progress per batch (batch sequence, events, cumulative events, status).
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from common.audit_logger import utcnow


class CdcEventCapture:
    """Persists CDC batch checkpoints to the cdc_generation_checkpoint table."""

    def __init__(self, spark, storage):
        self.spark = spark
        self.storage = storage

    def capture(
        self,
        checkpoint_id: str,
        batch_sequence: int,
        events_in_batch: int,
        cumulative_events: int,
        status: str = "RUNNING",
    ) -> None:
        """Append one checkpoint row for a completed CDC micro-batch."""
        schema = self.storage.schema_for("cdc_generation_checkpoint")
        row = {
            "checkpoint_id": checkpoint_id,
            "batch_sequence": int(batch_sequence),
            "events_in_batch": int(events_in_batch),
            "cumulative_events": int(cumulative_events),
            "last_successful_write": utcnow(),
            "generation_status": status,
            "updated_at": utcnow(),
        }
        frame = self.spark.createDataFrame([row], schema=schema)
        frame.write.mode("append").saveAsTable(
            self.storage.audit_table("cdc_generation_checkpoint")
        )

    def latest(self, checkpoint_id: str) -> Optional[Dict[str, Any]]:
        """Most recent checkpoint row for a checkpoint id (or None)."""
        rows = self.spark.sql(
            f"""
            SELECT checkpoint_id, batch_sequence, events_in_batch,
                   cumulative_events, last_successful_write, generation_status
            FROM {self.storage.audit_table('cdc_generation_checkpoint')}
            WHERE checkpoint_id = '{checkpoint_id}'
            ORDER BY batch_sequence DESC
            LIMIT 1
            """
        ).collect()
        return rows[0].asDict() if rows else None

    def history(self, checkpoint_id: str):
        """All checkpoint rows for a checkpoint id, ordered by batch sequence."""
        return self.spark.sql(
            f"""
            SELECT checkpoint_id, batch_sequence, events_in_batch,
                   cumulative_events, last_successful_write, generation_status
            FROM {self.storage.audit_table('cdc_generation_checkpoint')}
            WHERE checkpoint_id = '{checkpoint_id}'
            ORDER BY batch_sequence
            """
        )