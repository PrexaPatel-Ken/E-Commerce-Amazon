"""E-commerce event generation for streaming (simulated Kafka producer).

SIMULATION HONESTY: this module simulates an event bus. There is no real
Kafka - events are Python dicts serialized to JSONL files in a UC volume
directory (the "simulated topic"), and a Structured Streaming query ingests
those files. In production the same row shapes would come from a real
Kafka topic / event bus (see documentation/architecture.md).

Two usage modes:
1. HISTORICAL SEED (notebook 01): ``build_order_event_rows`` / ``build_transaction_event_rows``
   / ``build_wishlist_event_rows`` generate a configurable 12-month backlog
   of item-grain order events, payment transactions, and wishlist activity,
   written directly into the source_*_events Delta tables via DatasetGenerator.
2. LIVE STREAMING (notebook 02): ``StreamingEventGenerator`` produces mixed
   micro-batches of order/transaction/wishlist/shipment events near real time;
   notebook 02 writes them as JSONL into the simulated topic.

All rows honor the configured discrepancy rates. ``source_orders_events`` is
item-grain: order_id repeats across ~items_per_order rows; orders volume =
distinct order_ids, order_items volume = total rows in the table.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List, Tuple

from common.audit_logger import utcnow
from common.data_generator_utils import (
    ACTIVITY_TYPES,
    GenerationContext,
    ORDER_STATUSES,
    PAYMENT_METHODS,
    PAYMENT_METHODS_INVALID,
    PAYMENT_STATUSES,
    SHIPMENT_STATUSES,
)
from common.id_generator import (
    event_id,
    invalid_id,
    order_id as fmt_order_id,
    shipment_id as fmt_shipment_id,
    tracking_id as fmt_tracking_id,
    transaction_id as fmt_txn_id,
    wishlist_event_id as fmt_wish_id,
)

ORDER_STATUS_WEIGHTS = [5, 15, 25, 40, 8, 7]
PAYMENT_METHOD_WEIGHTS = [40, 25, 20, 15]
PAYMENT_STATUS_WEIGHTS = [80, 8, 8, 4]
ACTIVITY_WEIGHTS = [70, 30]
SHIPMENT_STATUS_WEIGHTS = [10, 20, 30, 25, 15]

# Invalid/typo variants used by the corruption branches
ORDER_STATUS_TYPOS = ["PLACED?", "confirm", "DELIVRED", "SHIPED"]
ACTIVITY_TYPOS = ["VIEWED", "add", "REMOV", "ADD_TO"]


def order_index_for_line(line_index: int, orders_total: int, items_total: int) -> int:
    """Map an item-grain row index to its order index (even spread, in range)."""
    if items_total <= 0:
        return 0
    return min((line_index * orders_total) // items_total, orders_total - 1)


# ---------------------------------------------------------------------------
# Historical seed builders (item/row grain, 12-month window)
# ---------------------------------------------------------------------------
def build_order_event_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    """Item-grain order events: one row per order line (~2 lines per order)."""
    orders_total = int(ctx.pools["orders_total"])
    items_total = int(ctx.pools["order_items_total"])
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        oi = order_index_for_line(i, orders_total, items_total)
        rng = ctx.rng
        quantity = rng.randint(1, 5)
        unit_price = round(rng.uniform(5, 2000), 2)
        placed = ctx.sampler.sample(rng)
        row = {
            "event_id": event_id(),
            "order_id": fmt_order_id(oi),
            "customer_id": ctx.pick("customers"),
            "product_id": ctx.pick("products"),
            "quantity": quantity,
            "order_amount": round(quantity * unit_price, 2),
            "order_status": rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS)[0],
            "order_timestamp": placed,
            "event_timestamp": placed + timedelta(seconds=rng.randint(1, 300)),
        }
        _corrupt_order_event(ctx, row)
        rows.append(row)
    return rows


def _corrupt_order_event(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["order_id"]
    if ctx.hit("null_values"):
        row["customer_id"] = None
        ctx.log(key, "null_values", "order event is missing customer_id")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "order event references a product that does not exist")
    if ctx.hit("invalid_business_values"):
        row["quantity"] = rng.choice([0, -1, -3])
        ctx.log(key, "invalid_business_values", "zero or negative order quantity")
    if ctx.hit("invalid_business_values"):
        row["order_amount"] = -round(abs(rng.uniform(10, 900)), 2)
        ctx.log(key, "invalid_business_values", "negative order amount")
    if ctx.hit("conflicting_updates"):
        # order status DELIVERED but order placed in the future (conflict)
        row["order_status"] = "DELIVERED"
        row["order_timestamp"] = utcnow() + timedelta(days=rng.randint(1, 30))
        ctx.log(key, "conflicting_updates", "order status DELIVERED but order placed in the future")
    if ctx.hit("conflicting_updates"):
        # event emitted before the order was placed (incorrect timestamp order)
        row["event_timestamp"] = row["order_timestamp"] - timedelta(minutes=rng.randint(1, 600))
        ctx.log(key, "conflicting_updates", "event_timestamp earlier than order_timestamp")
    if ctx.hit("incorrect_formats"):
        row["order_status"] = rng.choice(ORDER_STATUS_TYPOS)
        ctx.log(key, "incorrect_formats", "order status uses an incorrect format/typo")


def build_transaction_event_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    """Payment transaction events (one per order, sometimes multiple attempts)."""
    rng = ctx.rng
    rows: List[Dict[str, Any]] = []
    previous_order: Any = None
    for i in range(start, start + count):
        multiple_attempts = ctx.hit("duplicate_records")
        if multiple_attempts and previous_order is not None:
            order = previous_order
            ctx.log(order, "duplicate_records", "multiple transaction attempts for the same order")
        else:
            order = ctx.pick("orders")
        previous_order = order
        amount = round(rng.uniform(10, 6000), 2)
        ts = ctx.sampler.sample(rng)
        row = {
            "event_id": event_id(),
            "transaction_id": fmt_txn_id(i),
            "order_id": order,
            "customer_id": ctx.pick("customers"),
            "transaction_amount": amount,
            "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS)[0],
            "payment_status": rng.choices(PAYMENT_STATUSES, weights=PAYMENT_STATUS_WEIGHTS)[0],
            "transaction_timestamp": ts,
            "event_timestamp": ts + timedelta(seconds=rng.randint(1, 120)),
        }
        _corrupt_transaction_event(ctx, row)
        rows.append(row)
    return rows


def _corrupt_transaction_event(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["transaction_id"]
    if ctx.hit("null_values"):
        row["customer_id"] = None
        ctx.log(key, "null_values", "transaction event is missing customer_id")
    if ctx.hit("incorrect_formats"):
        row["payment_method"] = rng.choice(PAYMENT_METHODS_INVALID)
        ctx.log(key, "incorrect_formats", "invalid payment method")
    if ctx.hit("invalid_business_values"):
        row["transaction_amount"] = -round(abs(rng.uniform(10, 3000)), 2)
        ctx.log(key, "invalid_business_values", "negative transaction amount")
    if ctx.hit("invalid_business_values"):
        row["payment_status"] = "FAILED"
        ctx.log(key, "invalid_business_values", "failed payment associated with a successful order")
    if ctx.hit("conflicting_updates"):
        row["transaction_amount"] = round(row["transaction_amount"] * rng.uniform(0.2, 3.0), 2)
        ctx.log(key, "conflicting_updates", "transaction amount mismatches the order total")
    if ctx.hit("late_arriving_records"):
        row["event_timestamp"] = row["transaction_timestamp"] + timedelta(days=rng.randint(1, 30))
        ctx.log(key, "late_arriving_records", "transaction event arrived well after the transaction")


def build_wishlist_event_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    """Wishlist add/remove activity events."""
    rng = ctx.rng
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        ts = ctx.sampler.sample(rng)
        row = {
            "event_id": event_id(),
            "wishlist_event_id": fmt_wish_id(i),
            "customer_id": ctx.pick("customers"),
            "product_id": ctx.pick("products"),
            "activity_type": rng.choices(ACTIVITY_TYPES, weights=ACTIVITY_WEIGHTS)[0],
            "event_timestamp": ts,
        }
        _corrupt_wishlist_event(ctx, row)
        rows.append(row)
    return rows


def _corrupt_wishlist_event(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["wishlist_event_id"]
    if ctx.hit("null_values"):
        row["customer_id"] = None
        ctx.log(key, "null_values", "wishlist event is missing customer_id")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "wishlist event references a product that does not exist")
    if ctx.hit("incorrect_formats"):
        row["activity_type"] = rng.choice(ACTIVITY_TYPOS)
        ctx.log(key, "incorrect_formats", "wishlist activity type uses an invalid value")
    if ctx.hit("late_arriving_records"):
        row["event_timestamp"] = utcnow() - timedelta(days=rng.randint(1, 30))
        ctx.log(key, "late_arriving_records", "wishlist event arrived late (out-of-order activity)")


def build_shipment_event_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    """Shipment tracking events (live stream; also usable for seeds)."""
    rng = ctx.rng
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        ts = ctx.sampler.sample(rng)
        row = {
            "event_id": event_id(),
            "shipment_id": (
                ctx.pick("shipments") if ctx.pools.get("shipments") else fmt_shipment_id(rng.randint(0, 10_000_000))
            ),
            "order_id": ctx.pick("orders") if ctx.pools.get("orders") else invalid_id("ORD"),
            "customer_id": ctx.pick("customers"),
            "tracking_id": fmt_tracking_id(rng),
            "shipment_status": rng.choices(SHIPMENT_STATUSES, weights=SHIPMENT_STATUS_WEIGHTS)[0],
            "shipment_timestamp": ts,
            "event_timestamp": ts + timedelta(minutes=rng.randint(1, 180)),
        }
        _corrupt_shipment_event(ctx, row)
        rows.append(row)
    return rows


def _corrupt_shipment_event(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["shipment_id"]
    if ctx.hit("null_values"):
        row["tracking_id"] = None
        ctx.log(key, "null_values", "shipment event is missing tracking_id")
    if ctx.hit("invalid_foreign_keys"):
        row["order_id"] = invalid_id("ORD")
        ctx.log(key, "invalid_foreign_keys", "shipment event references an order that does not exist")
    if ctx.hit("incorrect_formats"):
        row["shipment_status"] = rng.choice(SHIPMENT_STATUS_TYPOS_LIST)
        ctx.log(key, "incorrect_formats", "shipment status uses an incorrect format/typo")
    if ctx.hit("late_arriving_records"):
        row["event_timestamp"] = row["shipment_timestamp"] + timedelta(days=rng.randint(1, 14))
        ctx.log(key, "late_arriving_records", "shipment event arrived late (out-of-order update)")


SHIPMENT_STATUS_TYPOS_LIST = ["INTRANSIT", "OUT FOR DELIVRY", "DELEVERED", "PICKED UP"]


# ---------------------------------------------------------------------------
# Live streaming micro-batch generator (simulated producer, notebook 02)
# ---------------------------------------------------------------------------
class StreamingEventGenerator:
    """Builds mixed micro-batches of realistic near-real-time events.

    Event type mix comes from ``streaming.event_type_weights`` in config.yaml.
    Events reference REAL ids from the generated master/event tables (pools
    attached by the caller), so streaming data joins with historical data.
    """

    def __init__(self, config: Dict[str, Any], pools: Dict[str, Any]):
        self.config = config
        self.pools = pools
        weights = config["streaming"]["event_type_weights"]
        self.event_types = list(weights)
        self.event_weights = [weights[k] for k in self.event_types]

    def generate_micro_batch(
        self, n: int, batch_seq: int, batch_id, buffer
    ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
        """Return (rows, per-type counts). Rows carry an ``event_type`` key for
        routing to the right source_*_events table by the consumer."""
        ctx = GenerationContext(self.config, "streaming_live", batch_seq, dirty=True)
        ctx.pools = self.pools
        ctx.batch_id = batch_id
        ctx.log_buffer = buffer
        rows: List[Dict[str, Any]] = []
        counts = {name: 0 for name in self.event_types}
        for _ in range(n):
            etype = ctx.rng.choices(self.event_types, weights=self.event_weights)[0]
            if etype == "order":
                row = self._live_order(ctx)
            elif etype == "transaction":
                row = self._live_transaction(ctx)
            elif etype == "wishlist":
                row = self._live_wishlist(ctx)
            elif etype == "shipment":
                row = self._live_shipment(ctx)
            else:
                raise ValueError(f"Unknown event type '{etype}' (check event_type_weights in config.yaml)")
            row["event_type"] = etype
            counts[etype] = counts.get(etype, 0) + 1
            rows.append(row)
        return rows, counts

    # --------------------------------------------------------- live builders
    def _live_order(self, ctx: GenerationContext) -> Dict[str, Any]:
        rng = ctx.rng
        now = utcnow()
        placed = now - timedelta(seconds=rng.randint(5, 7200))
        quantity = rng.randint(1, 5)
        unit_price = round(rng.uniform(5, 2000), 2)
        row = {
            "event_id": event_id(),
            "order_id": ctx.pick("orders"),
            "customer_id": ctx.pick("customers"),
            "product_id": ctx.pick("products"),
            "quantity": quantity,
            "order_amount": round(quantity * unit_price, 2),
            "order_status": rng.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS)[0],
            "order_timestamp": placed,
            "event_timestamp": now,
        }
        if ctx.hit("late_arriving_records"):
            row["order_timestamp"] = now - timedelta(days=rng.randint(1, 14))
            ctx.log(row["order_id"], "late_arriving_records", "live order event for an order placed days ago")
        if ctx.hit("conflicting_updates"):
            row["event_timestamp"] = row["order_timestamp"] - timedelta(minutes=rng.randint(1, 600))
            ctx.log(row["order_id"], "conflicting_updates", "event_timestamp earlier than order_timestamp")
        return row

    def _live_transaction(self, ctx: GenerationContext) -> Dict[str, Any]:
        rng = ctx.rng
        now = utcnow()
        ts = now - timedelta(seconds=rng.randint(5, 3600))
        row = {
            "event_id": event_id(),
            "transaction_id": fmt_txn_id(rng.randint(10_000_000, 99_999_999)),
            "order_id": ctx.pick("orders"),
            "customer_id": ctx.pick("customers"),
            "transaction_amount": round(rng.uniform(10, 6000), 2),
            "payment_method": rng.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS)[0],
            "payment_status": rng.choices(PAYMENT_STATUSES, weights=PAYMENT_STATUS_WEIGHTS)[0],
            "transaction_timestamp": ts,
            "event_timestamp": now,
        }
        if ctx.hit("incorrect_formats"):
            row["payment_method"] = rng.choice(PAYMENT_METHODS_INVALID)
            ctx.log(row["transaction_id"], "incorrect_formats", "invalid payment method")
        if ctx.hit("invalid_business_values"):
            row["transaction_amount"] = -round(abs(rng.uniform(10, 3000)), 2)
            ctx.log(row["transaction_id"], "invalid_business_values", "negative transaction amount")
        return row

    def _live_wishlist(self, ctx: GenerationContext) -> Dict[str, Any]:
        rng = ctx.rng
        now = utcnow()
        row = {
            "event_id": event_id(),
            "wishlist_event_id": fmt_wish_id(rng.randint(10_000_000, 99_999_999)),
            "customer_id": ctx.pick("customers"),
            "product_id": ctx.pick("products"),
            "activity_type": rng.choices(ACTIVITY_TYPES, weights=ACTIVITY_WEIGHTS)[0],
            "event_timestamp": now - timedelta(seconds=rng.randint(1, 300)),
        }
        if ctx.hit("invalid_foreign_keys"):
            row["product_id"] = invalid_id("PROD")
            ctx.log(row["wishlist_event_id"], "invalid_foreign_keys", "wishlist event references a product that does not exist")
        return row

    def _live_shipment(self, ctx: GenerationContext) -> Dict[str, Any]:
        rng = ctx.rng
        now = utcnow()
        ts = now - timedelta(hours=rng.randint(1, 72))
        row = {
            "event_id": event_id(),
            "shipment_id": (
                ctx.pick("shipments") if ctx.pools.get("shipments") else fmt_shipment_id(rng.randint(10_000_000, 99_999_999))
            ),
            "order_id": ctx.pick("orders") if ctx.pools.get("orders") else invalid_id("ORD"),
            "customer_id": ctx.pick("customers"),
            "tracking_id": fmt_tracking_id(rng),
            "shipment_status": rng.choices(SHIPMENT_STATUSES, weights=SHIPMENT_STATUS_WEIGHTS)[0],
            "shipment_timestamp": ts,
            "event_timestamp": now,
        }
        if ctx.hit("late_arriving_records"):
            row["shipment_timestamp"] = now - timedelta(days=rng.randint(1, 14))
            ctx.log(row["shipment_id"], "late_arriving_records", "out-of-order shipment update event")
        if ctx.hit("incorrect_formats"):
            row["shipment_status"] = rng.choice(SHIPMENT_STATUS_TYPOS_LIST)
            ctx.log(row["shipment_id"], "incorrect_formats", "shipment status uses an incorrect format/typo")
        return row