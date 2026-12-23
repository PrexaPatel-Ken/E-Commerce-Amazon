"""Vendor catalog batch-file generation (vendor-product listings).

Each row lists one product in one vendor's catalog: the listing price applies
a vendor-specific markup to the reference product price, and names/categories
track ``ref_products`` so clean rows join back to master data. Configured
discrepancies: null product names, invalid vendor/product foreign keys,
negative listing prices, category format typos.
"""
from __future__ import annotations

from typing import Any, Dict, List

from common.data_generator_utils import GenerationContext
from common.id_generator import catalog_id as fmt_catalog_id, invalid_id

CATEGORY_TYPOS = ["electrnics", "Fashon", "home & kitchen", "Bookss", "grocerry"]


def build_catalog_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    product = ctx.pick("products")
    markup = rng.uniform(0.85, 1.15)
    return {
        "catalog_id": fmt_catalog_id(i),
        "vendor_id": ctx.pick("vendors"),
        "product_id": product["product_id"],
        "product_name": product["product_name"],
        "category": product["category"],
        "price": round(float(product["price"]) * markup, 2),
    }


def corrupt_catalog(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    key = row["catalog_id"]
    if ctx.hit("null_values"):
        row["product_name"] = None
        ctx.log(key, "null_values", "catalog listing is missing product_name")
    if ctx.hit("invalid_foreign_keys"):
        row["vendor_id"] = invalid_id("VEND")
        ctx.log(key, "invalid_foreign_keys", "listing references a vendor that does not exist")
    if ctx.hit("invalid_foreign_keys"):
        row["product_id"] = invalid_id("PROD")
        ctx.log(key, "invalid_foreign_keys", "listing references a product that does not exist")
    if ctx.hit("invalid_business_values"):
        row["price"] = -round(abs(rng.uniform(5, 500)), 2)
        ctx.log(key, "invalid_business_values", "negative listing price")
    if ctx.hit("incorrect_formats"):
        row["category"] = rng.choice(CATEGORY_TYPOS)
        ctx.log(key, "incorrect_formats", "category uses an incorrect format/typo")


def build_catalog_rows(ctx: GenerationContext, start: int, count: int) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_catalog_base(ctx, i)
        if ctx.dirty:
            corrupt_catalog(ctx, row)
        rows.append(row)
    return rows
