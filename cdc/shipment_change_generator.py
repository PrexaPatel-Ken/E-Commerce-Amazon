"""CDC (change data capture) event generation for shipment changes.

SIMULATION HONESTY: these rows simulate a database CDC stream - INSERT /
UPDATE / DELETE events captured from the (simulated) OLTP shipments table,
with before/after values, monotonically increasing event sequences, and
realistic capture noise: out-of-order sequences, duplicate events,
late-arriving events, and invalid shipment references. In production this
stream would be produced by a CDC capture tool (Debezium, GoldenGate, DMS);
here it is generated directly into ``source_shipment_cdc_events``.

By design NO Silver MERGE is applied to these events - the project scope is
source generation and ingestion only. Downstream consumers would apply the
changes with MERGE INTO / Auto CDC in a Silver layer.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List, Optional, Tuple

from common.data_generator_utils import SHIPMENT_STATUSES, GenerationContext
from common.id_generator import (
    change_id as fmt_change_id,
    invalid_id,
    tracking_id as fmt_tracking_id,
)

OPERATIONS = ["I", "U", "D"]


def _status_transition(rng) -> Tuple[str, str]:
    """Old -> new status pairs that follow the shipment lifecycle."""
    old = rng.choice(SHIPMENT_STATUSES)
    index = SHIPMENT_STATUSES.index(old)
    new = SHIPMENT_STATUSES[min(index + 1, len(SHIPMENT_STATUSES) - 1)]
    if new == old:  # already at the last stage; step back for a visible change
        new = SHIPMENT_STATUSES[max(index - 1, 0)]
    return old, new


def _build_one_change(
    ctx: GenerationContext, i: int, cdc_cfg: Dict[str, Any]
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    rng = ctx.rng
    weights = [float(cdc_cfg["operation_weights"].get(op, 0.0)) for op in OPERATIONS]
    operation = rng.choices(OPERATIONS, weights=weights)[0]

    if operation == "I":
        old_status, old_tracking = None, None
        new_status, new_tracking = rng.choice(SHIPMENT_STATUSES), fmt_tracking_id(rng)
    elif operation == "U":
        old_status, new_status = _status_transition(rng)
        old_tracking, new_tracking = fmt_tracking_id(rng), fmt_tracking_id(rng)
    else:  # D
        old_status, old_tracking = rng.choice(SHIPMENT_STATUSES), fmt_tracking_id(rng)
        new_status, new_tracking = None, None

    captured = ctx.sampler.sample(rng)
    row = {
        "change_id": fmt_change_id(i),
        "shipment_id": ctx.pick("shipments"),
        "operation": operation,
        "old_status": old_status,
        "new_status": new_status,
        "old_tracking_id": old_tracking,
        "new_tracking_id": new_tracking,
        "event_timestamp": captured,
        "event_sequence": i,
    }

    # --- capture noise (each gated by config + discrepancy rates) ---
    if cdc_cfg.get("enable_out_of_order_events", True) and ctx.hit("conflicting_updates"):
        row["event_sequence"] = max(0, i - rng.randint(1, 200))
        ctx.log(row["change_id"], "conflicting_updates", "out-of-order CDC event sequence")
    if ctx.hit("invalid_foreign_keys"):
        row["shipment_id"] = invalid_id("SHIP")
        ctx.log(row["change_id"], "invalid_foreign_keys", "CDC event references a shipment that does not exist")
    if ctx.hit("late_arriving_records"):
        row["event_timestamp"] = row["event_timestamp"] - timedelta(days=rng.randint(5, 60))
        ctx.log(row["change_id"], "late_arriving_records", "late-arriving CDC event (captured much earlier than neighbors)")

    duplicate = None
    if cdc_cfg.get("enable_duplicate_cdc_events", True) and ctx.hit("duplicate_records"):
        # same change emitted twice by the capture pipeline (exact copy)
        duplicate = dict(row)
        ctx.log(row["change_id"], "duplicate_records", "duplicate CDC event (same change captured twice)")
    return row, duplicate


def build_shipment_change_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    """CDC change events; may return MORE than ``count`` rows when duplicate
    capture events are injected (the generic engine counts actual rows)."""
    cdc_cfg = ctx.config["cdc"]
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        row, duplicate = _build_one_change(ctx, i, cdc_cfg)
        rows.append(row)
        if duplicate is not None:
            rows.append(duplicate)
    return rows