"""Batch ingestion orchestrator for the batch-file source datasets.

Runs the four batch datasets (vendor catalog, inventory, vendor offers,
coupons) sequentially through the generic engine. Production honesty: each
dataset simulates a nightly vendor batch file (SFTP drop / ERP extract)
loaded into a Delta source table. Failures are isolated - the engine writes
a FAILED audit row carrying the error message and re-raises; this
orchestrator catches per dataset so one broken feed does not stop the
remaining ones, and returns a success/fail summary list for batch logging.
No Silver MERGE is performed anywhere (source layer only, by design).
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from batch.catalog_generator import build_catalog_rows
from batch.coupons_generator import build_coupon_rows
from batch.inventory_generator import build_inventory_rows
from batch.offers_generator import build_offer_rows

logger = logging.getLogger(__name__)

# Ordered run list; volumes come from config (execution profile aware).
BATCH_DATASET_SPECS = [
    {
        "dataset_name": "source_vendor_catalog",
        "table_key": "vendor_catalog",
        "volume_key": "vendor_catalog",
        "row_builder": build_catalog_rows,
        "seed_key": "vendor_catalog",
        "checkpoint_key": "source_vendor_catalog",
    },
    {
        "dataset_name": "source_inventory",
        "table_key": "inventory",
        "volume_key": "inventory",
        "row_builder": build_inventory_rows,
        "seed_key": "inventory",
        "checkpoint_key": "source_inventory",
    },
    {
        "dataset_name": "source_vendor_offers",
        "table_key": "vendor_offers",
        "volume_key": "vendor_offers",
        "row_builder": build_offer_rows,
        "seed_key": "vendor_offers",
        "checkpoint_key": "source_vendor_offers",
    },
    {
        "dataset_name": "source_coupons",
        "table_key": "coupons",
        "volume_key": "coupons",
        "row_builder": build_coupon_rows,
        "seed_key": "coupons",
        "checkpoint_key": "source_coupons",
    },
]


def run_batch_generation(
    generator,
    volumes: Dict[str, int],
    pools: Dict[str, List[Any]],
    dataset_names: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Generate all batch datasets sequentially with isolated failures.

    Returns one summary dict per dataset: the engine's COMPLETED summary, or a
    FAILED summary carrying the error message (the engine also writes the
    FAILED terminal audit row before re-raising).
    """
    summaries: List[Dict[str, Any]] = []
    for spec in BATCH_DATASET_SPECS:
        if dataset_names is not None and spec["dataset_name"] not in dataset_names:
            continue
        logger.info(
            "Batch run: %s (target=%d)", spec["dataset_name"], volumes[spec["volume_key"]]
        )
        try:
            summary = generator.generate(
                dataset_name=spec["dataset_name"],
                table_kind="source",
                table_key=spec["table_key"],
                total=int(volumes[spec["volume_key"]]),
                row_builder=spec["row_builder"],
                source_type="batch_file",
                dirty=True,
                seed_key=spec["seed_key"],
                checkpoint_key=spec["checkpoint_key"],
                pools=pools,
            )
        except Exception as exc:  # noqa: BLE001 - isolate one broken feed
            logger.error("Batch dataset '%s' FAILED: %s", spec["dataset_name"], exc)
            summary = {
                "dataset": spec["dataset_name"],
                "requested": volumes[spec["volume_key"]],
                "status": "FAILED",
                "error": str(exc),
            }
        summaries.append(summary)
    return summaries
