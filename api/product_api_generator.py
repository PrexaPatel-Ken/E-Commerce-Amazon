"""Mock product-API dataset generation (external vendor catalog API view).

The product API is an EXTERNAL SYSTEM view of the catalog: it shares the
product id space with the internal ref catalog (so cross-dataset
relationships remain validatable) but carries its own field values and its
own discrepancies - the API layer is a separate ingestion channel.
``updated_at`` values are staggered across a recent 90-day window so
incremental extraction (``updated_since``) has fresh records to pick up.

SIMULATION HONESTY: no HTTP is involved. These records become the JSONL
backing store served by ``MockApiServer``; notebook 07 extracts them
through the paginated API path as a production client would.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

from common.audit_logger import utcnow
from common.data_generator_utils import STOCK_STATUS_TYPOS, build_product_base
from common.id_generator import invalid_id


def build_product_api_records(ctx, start: int, count: int) -> List[Dict[str, Any]]:
    """API-shaped product records matching the source_products_api schema
    (ingestion metadata columns are added later, at extraction time)."""
    rng = ctx.rng
    rows: List[Dict[str, Any]] = []
    for i in range(start, start + count):
        base = build_product_base(ctx, i)
        row = {
            "product_id": base["product_id"],
            "product_name": base["product_name"],
            "category": base["category"],
            "brand": base["brand"],
            "price": base["price"],
            "rating": base["rating"],
            "stock_status": base["stock_status"],
            "created_at": base["created_at"],
            "updated_at": utcnow() - timedelta(days=rng.randint(0, 90), hours=rng.randint(0, 23)),
        }
        if ctx.dirty:
            _corrupt_product_api(ctx, rng, row)
        rows.append(row)
    return rows


def _corrupt_product_api(ctx, rng, row: Dict[str, Any]) -> None:
    """Apply API-layer discrepancies (logged, never repaired)."""
    key = row["product_id"]
    if ctx.hit("null_values"):
        row["product_name"] = None
        ctx.log(key, "null_values", "API product record missing product_name")
    if ctx.hit("null_values"):
        row["brand"] = None
        ctx.log(key, "null_values", "API product record missing brand")
    if ctx.hit("invalid_business_values"):
        row["price"] = -round(rng.uniform(1, 100), 2)
        ctx.log(key, "invalid_business_values", "API product record has a negative price")
    if ctx.hit("invalid_business_values"):
        row["rating"] = round(rng.uniform(5.5, 9.9), 1)
        ctx.log(key, "invalid_business_values", "API product rating outside valid range")
    if ctx.hit("incorrect_formats"):
        row["stock_status"] = rng.choice(STOCK_STATUS_TYPOS)
        ctx.log(key, "incorrect_formats", "API product stock_status uses an incorrect format/typo")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "API product record references a product that does not exist")