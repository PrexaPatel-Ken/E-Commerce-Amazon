"""Vendor offers batch-file generation (per-product discount windows).

Each row is one vendor's discount window for one product: a discount
percentage and a start/end date range inside the historical window. Configured
discrepancies: null discounts, invalid vendor/product foreign keys, discounts
above 100%, end dates before start dates, status format typos.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

from common.data_generator_utils import OFFER_STATUSES, GenerationContext
from common.id_generator import invalid_id, offer_id as fmt_offer_id

OFFER_STATUS_WEIGHTS = [40, 25, 20, 15]  # ACTIVE, EXPIRED, SCHEDULED, CANCELLED
OFFER_STATUS_TYPOS = ["ACTVE", "SCHDULED", "cancelld", "expird"]


def build_offer_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    start = ctx.sampler.sample(rng).date()
    return {
        "offer_id": fmt_offer_id(i),
        "vendor_id": ctx.pick("vendors"),
        "product_id": ctx.pick("product_ids"),
        "discount_percentage": round(rng.uniform(5, 50), 2),
        "start_date": start,
        "end_date": start + timedelta(days=rng.randint(7, 120)),
        "offer_status": rng.choices(OFFER_STATUSES, weights=OFFER_STATUS_WEIGHTS)[0],
    }


def corrupt_offer(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["offer_id"]
    if ctx.hit("null_values"):
        row["discount_percentage"] = None
        ctx.log(key, "null_values", "offer is missing discount_percentage")
    if ctx.hit("invalid_foreign_keys"):
        row["vendor_id"] = invalid_id("VEND")
        ctx.log(key, "invalid_foreign_keys", "offer references a vendor that does not exist")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "offer references a product that does not exist")
    if ctx.hit("invalid_business_values"):
        row["discount_percentage"] = round(rng.uniform(100.5, 150.0), 2)
        ctx.log(key, "invalid_business_values", "discount percentage above 100")
    if ctx.hit("invalid_business_values"):
        row["end_date"] = row["start_date"] - timedelta(days=rng.randint(1, 30))
        ctx.log(key, "invalid_business_values", "offer end_date is before start_date")
    if ctx.hit("incorrect_formats"):
        row["offer_status"] = rng.choice(OFFER_STATUS_TYPOS)
        ctx.log(key, "incorrect_formats", "offer status uses an incorrect format/typo")


def build_offer_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_offer_base(ctx, i)
        if ctx.dirty:
            corrupt_offer(ctx, row)
        rows.append(row)
    return rows
