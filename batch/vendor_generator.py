"""Vendor master row builder + vendor-product relationship pools.

SIMULATION HONESTY: the batch datasets (vendor catalog, inventory, vendor
offers) describe vendor-product relationships. Valid foreign keys are drawn
from the reference tables (``ref_vendors``, ``ref_products``) so every clean
row joins back to real master data. In production these relationships would
arrive in nightly vendor feeds (SFTP drop, ERP extracts); here they are
generated directly. No Silver MERGE is performed anywhere in this project
(source layer only, by design).

``build_vendor_rows`` builds the vendor master rows for notebook 01
(``ref_vendors`` / ``source_vendors``) with the same builder contract as
``build_customer_rows`` / ``build_product_rows`` in common.data_generator_utils.
It was lost from this module during a late refactor and is restored here;
the row shapes, value pools, and discrepancy descriptions match the
originally delivered dataset (verified against the legacy audit log).
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Dict, List

from common.audit_logger import utcnow
from common.data_generator_utils import (
    CITIES,
    LAST_NAMES,
    VENDOR_STATUSES,
    GenerationContext,
)
from common.discrepancy_generator import bad_email
from common.id_generator import vendor_id


def load_batch_pools(spark, storage) -> Dict[str, List[Any]]:
    """Load valid vendor ids and product details for batch generation.

    Returns pools for ``GenerationContext.pick``:
    - ``vendors``: valid VEND ids from ``ref_vendors``
    - ``products``: product detail dicts (product_id, product_name, category,
      price) from ``ref_products`` - used by the catalog generator so listing
      names/categories track real master data
    - ``product_ids``: valid PROD ids for plain FK columns
    """
    vendor_ids = [
        row["vendor_id"]
        for row in spark.table(storage.ref_table("vendors"))
        .select("vendor_id")
        .na.drop()
        .collect()
    ]
    products = [
        {
            "product_id": row["product_id"],
            "product_name": row["product_name"],
            "category": row["category"],
            "price": float(row["price"]),
        }
        for row in spark.table(storage.ref_table("products"))
        .select("product_id", "product_name", "category", "price")
        .na.drop(subset=["product_id"])
        .collect()
    ]
    product_ids = [p["product_id"] for p in products]
    return {"vendors": vendor_ids, "products": products, "product_ids": product_ids}


# ---------------------------------------------------------------------------
# Vendor master row builder (notebook 01: ref_vendors / source_vendors).
# Clean base first (deterministic), then optional corruption - the engine
# (DatasetGenerator) handles batching, audit, and exact-duplicate injection.
# ---------------------------------------------------------------------------
VENDOR_SUFFIXES = [
    "Mart", "Enterprises", "Commerce", "Distribution", "Retail",
    "Traders", "Supplies", "Global",
]
VENDOR_STATUS_TYPOS = ["ACTVE", "SUSPENED", "inactiv", "IN-ACTIVE"]


def build_vendor_base(ctx: GenerationContext, i: int) -> Dict[str, Any]:
    rng = ctx.rng
    last = rng.choice(LAST_NAMES)
    city, state, country = rng.choice(CITIES)
    registered = ctx.sampler.sample(rng)
    status = rng.choices(VENDOR_STATUSES, weights=[85, 8.5, 6.5])[0]
    return {
        "vendor_id": vendor_id(i),
        "vendor_name": f"{last} {rng.choice(VENDOR_SUFFIXES)}",
        "email": f"contact@{last.lower()}{rng.randint(1, 99)}.com",
        "city": city,
        "state": state,
        "country": country,
        "registration_date": registered.date(),
        "vendor_status": status,
    }


def corrupt_vendor(ctx: GenerationContext, row: Dict[str, Any]) -> None:
    rng = ctx.rng
    vid = row["vendor_id"]
    if ctx.hit("null_values"):
        row["email"] = None
        ctx.log(vid, "null_values", "vendor email is missing (null)")
    if ctx.hit("null_values"):
        row["city"] = None
        row["state"] = None
        ctx.log(vid, "null_values", "vendor city and state are missing (null)")
    if ctx.hit("incorrect_formats") and row.get("email"):
        row["email"] = bad_email(rng)
        ctx.log(vid, "incorrect_formats", "vendor email has an invalid format")
    if ctx.hit("incorrect_formats"):
        row["vendor_status"] = rng.choice(VENDOR_STATUS_TYPOS)
        ctx.log(vid, "incorrect_formats", "vendor status uses an incorrect format/typo")
    if ctx.hit("invalid_business_values"):
        row["registration_date"] = (utcnow() + timedelta(days=rng.randint(30, 720))).date()
        ctx.log(vid, "invalid_business_values", "vendor registration_date is in the future")


def build_vendor_rows(
    ctx: GenerationContext, start: int, count: int
) -> List[Dict[str, Any]]:
    rows = []
    for i in range(start, start + count):
        row = build_vendor_base(ctx, i)
        if ctx.dirty:
            corrupt_vendor(ctx, row)
        rows.append(row)
    return rows