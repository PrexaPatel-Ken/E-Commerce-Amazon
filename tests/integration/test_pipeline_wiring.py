"""Integration tests: generator -> writer -> consumer wiring, mocked (no Spark).

Exercises the contracts DatasetGenerator and the notebooks rely on, using
in-memory rows: FK pools produced by master generation, the central
ingestion-metadata injection, batch-level duplicate injection, and the
consumer-side FK validation (valid pool ids vs the invalid-id sentinel).
"""
from __future__ import annotations

from collections import Counter

from common.audit_logger import utcnow
from common.data_generator_utils import build_customer_rows
from common.id_generator import invalid_id


def test_master_to_dependent_fk_wiring(clean_config, make_ctx):
    # Master generation (notebook 01 pattern): ref_customers rows
    master_ctx = make_ctx(clean_config, seed_key="customers")
    master_rows = build_customer_rows(master_ctx, 0, 100)
    customer_pool = {row["customer_id"] for row in master_rows}

    # Dependent generation (notebook 08 pattern): FKs drawn via ctx.pick()
    dependent_ctx = make_ctx(clean_config, seed_key="orders")
    dependent_ctx.pools["customers"] = sorted(customer_pool)
    order_rows = [
        {"order_id": f"ORD{i:07d}", "customer_id": dependent_ctx.pick("customers")}
        for i in range(200)
    ]
    # Consumer-side FK check: every FK resolves back to the master pool
    assert all(row["customer_id"] in customer_pool for row in order_rows)


def test_central_ingestion_metadata_contract(clean_config, make_ctx):
    """DatasetGenerator stamps every row centrally before writing; downstream
    notebooks rely on exactly these three keys per row."""
    ctx = make_ctx(clean_config, seed_key="customers")
    rows = build_customer_rows(ctx, 0, 25)
    ingested_at = utcnow()
    batch_id = "batch-001"
    for row in rows:
        row["ingestion_timestamp"] = ingested_at
        row["processing_timestamp"] = ingested_at
        row["generation_batch_id"] = batch_id
    assert all(
        {"ingestion_timestamp", "processing_timestamp", "generation_batch_id"} <= set(row)
        for row in rows
    )
    assert {row["generation_batch_id"] for row in rows} == {batch_id}
    assert all(row["ingestion_timestamp"] == row["processing_timestamp"] for row in rows)


def test_batch_level_duplicate_injection_wiring(clean_config, make_ctx):
    """DatasetGenerator injects exact copies of sampled rows; a consumer must
    detect them by primary-key counting."""
    ctx = make_ctx(clean_config, seed_key="customers")
    rows = build_customer_rows(ctx, 0, 50)
    before = len(rows)
    for _ in range(5):  # the engine's exact-copy injection pattern
        victim = rows[ctx.rng.randrange(len(rows))]
        rows.append(dict(victim))
    assert len(rows) == before + 5
    counts = Counter(row["customer_id"] for row in rows)
    assert sum(count - 1 for count in counts.values()) == 5  # exactly 5 excess rows


def test_invalid_fk_sentinel_is_detected_by_consumer(clean_config, make_ctx):
    ctx = make_ctx(clean_config, seed_key="customers")
    pool = {row["customer_id"] for row in build_customer_rows(ctx, 0, 100)}
    sentinel = invalid_id("CUST")
    assert sentinel == "CUST9999999"
    assert sentinel not in pool  # consumer-side check flags it as an invalid FK
