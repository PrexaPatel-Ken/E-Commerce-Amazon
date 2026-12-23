"""Mock customer-API dataset generation (external CRM API view).

The customer API is an EXTERNAL SYSTEM view of customer master data: it
shares the customer id space with the internal ref catalog but carries its
own values and discrepancies. ``updated_at`` values are staggered across a
recent 90-day window so incremental extraction has fresh records.

SIMULATION HONESTY: no HTTP is involved; these records become the JSONL
backing store served by ``MockApiServer`` and extracted by notebook 07
through the paginated API path.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

from common.audit_logger import utcnow
from common.data_generator_utils import bad_email, build_customer_base
from common.id_generator import invalid_id


def build_customer_api_records(ctx, start: int, count: int) -> List[Dict[str, Any]]:
    """API-shaped customer records matching the source_customers_api schema
    (ingestion metadata columns are added later, at extraction time)."""
    rng = ctx.rng
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        base = build_customer_base(ctx, i)
        row = {
            "customer_id": base["customer_id"],
            "customer_name": base["customer_name"],
            "email": base["email"],
            "city": base["city"],
            "state": base["state"],
            "customer_type": base["customer_type"],
            "registration_date": base["registration_date"],
            "updated_at": utcnow() - timedelta(days=rng.randint(0, 90), hours=rng.randint(0, 23)),
        }
        if ctx.dirty:
            _corrupt_customer_api(ctx, rng, row)
        rows.append(row)
    return rows


def _corrupt_customer_api(ctx, rng, row: Dict[str, Any]) -> None:
    """Apply API-layer discrepancies (logged, never repaired)."""
    key = row["customer_id"]
    if ctx.hit("null_values"):
        row["email"] = None
        ctx.log(key, "null_values", "API customer record missing email")
    if row["email"] is not None and ctx.hit("incorrect_formats"):
        row["email"] = bad_email(rng)
        ctx.log(key, "incorrect_formats", "API customer email uses an incorrect format")
    if ctx.hit("null_values"):
        row["city"] = None
        ctx.log(key, "null_values", "API customer record missing city")
    if ctx.hit("invalid_business_values"):
        row["customer_type"] = rng.choice(["VIP+", "unknown", ""])
        ctx.log(key, "invalid_business_values", "API customer_type is not a valid business value")
    if ctx.hit("invalid_foreign_keys"):
        row["customer_id"] = invalid_id("CUST")
        ctx.log(key, "invalid_foreign_keys", "API customer record references a customer that does not exist")