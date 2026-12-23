"""Coupon batch-file generation (marketing redemption codes).

Each row is one marketing coupon: a human-readable code, discount percentage,
minimum order amount, expiry date, and lifecycle status. Configured
discrepancies: null and malformed coupon codes, discounts above 100%,
negative minimum order amounts, expired-but-ACTIVE contradictions.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List

from common.data_generator_utils import COUPON_STATUSES, GenerationContext
from common.id_generator import coupon_code as fmt_coupon_code, coupon_id as fmt_coupon_id

COUPON_STATUS_WEIGHTS = [60, 25, 15]  # ACTIVE, EXPIRED, DISABLED
BAD_CODE_FORMATS = ["save now", "mega-sale", "fest 25 x", "extra%off"]


def build_coupon_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    base = ctx.sampler.sample(rng).date()
    return {
        "coupon_id": fmt_coupon_id(i),
        "coupon_code": fmt_coupon_code(i, rng),
        "discount_percentage": round(rng.uniform(5, 50), 2),
        "minimum_order_amount": round(rng.uniform(100, 5000), 2),
        "expiry_date": base + timedelta(days=rng.randint(30, 365)),
        "coupon_status": rng.choices(COUPON_STATUSES, weights=COUPON_STATUS_WEIGHTS)[0],
    }


def corrupt_coupon(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["coupon_id"]
    if ctx.hit("null_values"):
        row["coupon_code"] = None
        ctx.log(key, "null_values", "coupon is missing coupon_code")
    if ctx.hit("incorrect_formats"):
        row["coupon_code"] = f"{rng.choice(BAD_CODE_FORMATS)}{rng.randint(10, 99)}"
        ctx.log(key, "incorrect_formats", "coupon code uses an incorrect format")
    if ctx.hit("invalid_business_values"):
        row["discount_percentage"] = round(rng.uniform(100.5, 150.0), 2)
        ctx.log(key, "invalid_business_values", "discount percentage above 100")
    if ctx.hit("invalid_business_values"):
        row["minimum_order_amount"] = -round(abs(rng.uniform(50, 500)), 2)
        ctx.log(key, "invalid_business_values", "negative minimum order amount")
    if ctx.hit("conflicting_updates"):
        row["expiry_date"] = date.fromisoformat(str(ctx.hist["historical_start_date"])) - timedelta(days=rng.randint(1, 90))
        row["coupon_status"] = "ACTIVE"
        ctx.log(key, "conflicting_updates", "coupon is ACTIVE but expired before the historical window")


def build_coupon_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_coupon_base(ctx, i)
        if ctx.dirty:
            corrupt_coupon(ctx, row)
        rows.append(row)
    return rows
