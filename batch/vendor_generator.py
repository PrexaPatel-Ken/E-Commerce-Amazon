"""Vendor-product relationship pools for the batch-file datasets.

SIMULATION HONESTY: the batch datasets (vendor catalog, inventory, vendor
offers) describe vendor-product relationships. Valid foreign keys are drawn
from the reference tables (``ref_vendors``, ``ref_products``) so every clean
row joins back to real master data. In production these relationships would
arrive in nightly vendor feeds (SFTP drop, ERP extracts); here they are
generated directly. No Silver MERGE is performed anywhere in this project
(source layer only, by design).
"""
from __future__ import annotations

from typing import Any, Dict, List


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