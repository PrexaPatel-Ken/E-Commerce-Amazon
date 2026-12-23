"""CDC event write + measurement utilities.

The generic DatasetGenerator performs the actual Delta writes for CDC events
(with retries and audit); this module provides CDC-specific measurement used
by notebook 05 and the final validation step:
- per-operation (I/U/D) event counts
- out-of-order event detection (timestamp regressions within a shipment)
- duplicate change-event counting
- invalid shipment-reference counting (anti-join vs source_shipments)

All functions are read-only; nothing here repairs data.
"""
from __future__ import annotations

from typing import Dict


def cdc_operation_report(spark, table: str) -> Dict[str, int]:
    """Event counts per operation (I/U/D)."""
    rows = spark.sql(
        f"SELECT operation, COUNT(*) AS events FROM {table} GROUP BY operation"
    ).collect()
    return {row["operation"]: int(row["events"]) for row in rows}


def out_of_order_sequence_count(spark, table: str) -> int:
    """Events whose timestamp regresses vs the previous event of the same
    shipment when ordered by event_sequence (out-of-order capture noise)."""
    result = spark.sql(
        f"""
        WITH ordered AS (
            SELECT shipment_id, event_sequence, event_timestamp,
                   LAG(event_timestamp) OVER (
                       PARTITION BY shipment_id ORDER BY event_sequence
                   ) AS prev_timestamp
            FROM {table}
        )
        SELECT COUNT(*) AS n
        FROM ordered
        WHERE prev_timestamp IS NOT NULL AND event_timestamp < prev_timestamp
        """
    ).collect()[0]
    return int(result["n"])


def duplicate_change_count(spark, table: str) -> int:
    """Rows minus distinct change_ids (duplicate capture events)."""
    result = spark.sql(
        f"SELECT COUNT(*) AS total, COUNT(DISTINCT change_id) AS changes FROM {table}"
    ).collect()[0]
    return int(result["total"]) - int(result["changes"])


def invalid_shipment_reference_count(spark, events_table: str, shipments_table: str) -> int:
    """CDC events whose shipment_id does not exist in source_shipments."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS n
        FROM {events_table} e
        LEFT ANTI JOIN {shipments_table} s
          ON e.shipment_id = s.shipment_id
        WHERE e.shipment_id IS NOT NULL
        """
    ).collect()[0]
    return int(result["n"])