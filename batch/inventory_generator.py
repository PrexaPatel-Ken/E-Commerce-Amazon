"""Vendor inventory batch-file generation (stock levels per vendor product).

Each row records one vendor's stock position for one product: available and
reserved quantities plus a last-updated timestamp inside the historical
window. Configured discrepancies: null available quantities, invalid
vendor/product foreign keys, negative quantities, reserved exceeding
available (business-rule conflicts).
"""
from __future__ import annotations

from typing import Any, Dict, List

from common.data_generator_utils import GenerationContext
from common.id_generator import invalid_id, inventory_id as fmt_inventory_id


def build_inventory_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    available = rng.randint(0, 2000)
    reserved = rng.randint(0, available) if available > 0 else 0
    return {
        "inventory_id": fmt_inventory_id(i),
        "vendor_id": ctx.pick("vendors"),
        "product_id": ctx.pick("product_ids"),
        "available_quantity": available,
        "reserved_quantity": reserved,
        "last_updated": ctx.sampler.sample(rng),
    }


def corrupt_inventory(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["inventory_id"]
    if ctx.hit("null_values"):
        row["available_quantity"] = None
        ctx.log(key, "null_values", "inventory record is missing available_quantity")
    if ctx.hit("invalid_foreign_keys"):
        row["vendor_id"] = invalid_id("VEND")
        ctx.log(key, "invalid_foreign_keys", "inventory references a vendor that does not exist")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "inventory references a product that does not exist")
    if ctx.hit("invalid_business_values"):
        row["available_quantity"] = -rng.randint(1, 500)
        ctx.log(key, "invalid_business_values", "negative available quantity")
    if row["available_quantity"] is not None and ctx.hit("invalid_business_values"):
        row["reserved_quantity"] = row["available_quantity"] + rng.randint(1, 200)
        ctx.log(key, "invalid_business_values", "reserved_quantity exceeds available_quantity")


def build_inventory_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_inventory_base(ctx, i)
        if ctx.dirty:
            corrupt_inventory(ctx, row)
        rows.append(row)
    return rows
