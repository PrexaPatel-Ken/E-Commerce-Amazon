"""Audit logging for the E-Commerce Data Generation Platform.

Writes lifecycle rows to the ``data_generation_audit`` Delta table in the
configured audit schema. A RUNNING row is appended when a generation batch
starts and a terminal row (COMPLETED / FAILED) when it ends; the
09_generation_audit notebook reports the latest row per batch_id.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

logger = logging.getLogger(__name__)


def utcnow() -> datetime:
    """Naive UTC timestamp (Spark TIMESTAMP-compatible)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class AuditLogger:
    """Persists generation audit rows to the central audit table."""

    def __init__(self, spark, storage):
        """
        Args:
            spark: active SparkSession.
            storage: a common.storage_utils.StorageUtils instance (provides
                audit table names and schemas).
        """
        self.spark = spark
        self.storage = storage

    # ------------------------------------------------------------------ helpers
    def _append(self, row: dict) -> None:
        schema = self.storage.schema_for("data_generation_audit")
        df = self.spark.createDataFrame([row], schema=schema)
        df.write.mode("append").saveAsTable(self.storage.audit_table("data_generation_audit"))

    # ------------------------------------------------------------------- public
    def start_generation(
        self, dataset_name: str, source_type: str, requested_record_count: int
    ) -> str:
        """Append a RUNNING audit row and return a unique generation_batch_id."""
        batch_id = f"{dataset_name}-{uuid.uuid4().hex[:12]}"
        row = {
            "generation_batch_id": batch_id,
            "dataset_name": dataset_name,
            "source_type": source_type,
            "requested_record_count": int(requested_record_count),
            "generated_record_count": 0,
            "ingested_record_count": 0,
            "discrepancy_record_count": 0,
            "generation_start_timestamp": utcnow(),
            "generation_end_timestamp": None,
            "generation_status": "RUNNING",
            "error_message": None,
        }
        self._append(row)
        logger.info(
            "Audit START %s dataset=%s requested=%s",
            batch_id,
            dataset_name,
            requested_record_count,
        )
        return batch_id

    def complete_generation(
        self,
        batch_id: str,
        dataset_name: str,
        source_type: str,
        requested_record_count: int,
        generated_record_count: int,
        ingested_record_count: int,
        discrepancy_record_count: int,
        generation_start_timestamp: datetime,
        generation_status: str = "COMPLETED",
        error_message: Optional[str] = None,
    ) -> None:
        """Append the terminal audit row for a generation batch."""
        if error_message:
            error_message = str(error_message)[:2000]  # keep audit rows bounded
        row = {
            "generation_batch_id": batch_id,
            "dataset_name": dataset_name,
            "source_type": source_type,
            "requested_record_count": int(requested_record_count),
            "generated_record_count": int(generated_record_count),
            "ingested_record_count": int(ingested_record_count),
            "discrepancy_record_count": int(discrepancy_record_count),
            "generation_start_timestamp": generation_start_timestamp,
            "generation_end_timestamp": utcnow(),
            "generation_status": generation_status,
            "error_message": error_message,
        }
        self._append(row)
        logger.info(
            "Audit END %s dataset=%s status=%s generated=%s ingested=%s discrepancies=%s",
            batch_id,
            dataset_name,
            generation_status,
            generated_record_count,
            ingested_record_count,
            discrepancy_record_count,
        )
