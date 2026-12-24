"""Unit tests: TimestampSampler, GenerationContext, master row builders.

The row builders are pure Python (Spark write happens later in DatasetGenerator),
so both the clean reference contract and the rate-1.0 dirty path are testable
offline, deterministically.
"""
from __future__ import annotations

import random
import re
from datetime import date

import pytest

from batch.vendor_generator import VENDOR_SUFFIXES, build_vendor_rows
from common.data_generator_utils import (
    BRANDS,
    CATEGORIES,
    CUSTOMER_TYPES,
    PRICE_RANGES,
    STOCK_STATUSES,
    TimestampSampler,
    build_customer_rows,
    build_product_rows,
)
from common.discrepancy_generator import DISCREPANCY_TYPES, SEVERITY
from conftest import HIST_END, HIST_START, make_config

VALID_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
VALID_PHONE = re.compile(r"^\+\d{1,2} \d{5} \d{5}$")

WINDOW_START = date.fromisoformat(HIST_START)
WINDOW_END = date.fromisoformat(HIST_END)


# ---------------------------------------------------------------------------
# Reproducibility (deterministic per-dataset seeds)
# ---------------------------------------------------------------------------
def test_generation_is_reproducible_for_identical_inputs(make_ctx):
    config = make_config()
    rows_a = build_customer_rows(make_ctx(config), 0, 50)
    rows_b = build_customer_rows(make_ctx(config), 0, 50)
    assert rows_a == rows_b


def test_different_batch_seq_changes_the_stream(make_ctx):
    config = make_config()
    rows_a = build_customer_rows(make_ctx(config, batch_seq=0), 0, 50)
    rows_b = build_customer_rows(make_ctx(config, batch_seq=1), 0, 50)
    assert rows_a != rows_b


# ---------------------------------------------------------------------------
# Clean master rows (reference-table contract)
# ---------------------------------------------------------------------------
def test_clean_customer_rows_satisfy_reference_contract(clean_config, make_ctx):
    ctx = make_ctx(clean_config)
    rows = build_customer_rows(ctx, 0, 100)
    assert len(rows) == 100
    assert len({row["customer_id"] for row in rows}) == 100
    for row in rows:
        assert re.fullmatch(r"CUST\d{7}", row["customer_id"])
        assert VALID_EMAIL.fullmatch(row["email"])
        assert VALID_PHONE.fullmatch(row["phone_number"])
        assert row["customer_type"] in CUSTOMER_TYPES
        assert WINDOW_START <= row["registration_date"] <= WINDOW_END
        assert row["updated_at"].date() >= row["registration_date"]
        assert row["customer_name"] and row["city"] and row["country"]
    assert len(ctx.log_buffer) == 0  # clean generation logs no discrepancies


def test_clean_product_rows_satisfy_reference_contract(clean_config, make_ctx):
    ctx = make_ctx(clean_config, seed_key="products")
    rows = build_product_rows(ctx, 0, 100)
    assert len({row["product_id"] for row in rows}) == 100
    for row in rows:
        assert row["category"] in CATEGORIES
        assert row["subcategory"] in CATEGORIES[row["category"]]
        assert row["brand"] in BRANDS[row["category"]]
        low, high = PRICE_RANGES[row["category"]]
        assert low <= row["price"] <= high
        assert 1.0 <= row["rating"] <= 5.0
        assert row["stock_status"] in STOCK_STATUSES
        assert WINDOW_START <= row["created_at"].date() <= WINDOW_END
    assert len(ctx.log_buffer) == 0


def test_clean_vendor_rows_satisfy_reference_contract(clean_config, make_ctx):
    ctx = make_ctx(clean_config, seed_key="vendors")
    rows = build_vendor_rows(ctx, 0, 60)
    assert len({row["vendor_id"] for row in rows}) == 60
    for row in rows:
        assert re.fullmatch(r"VEND\d{7}", row["vendor_id"])
        assert row["vendor_name"].split()[-1] in VENDOR_SUFFIXES
        assert VALID_EMAIL.fullmatch(row["email"])
        assert row["vendor_status"] in ("ACTIVE", "SUSPENDED", "INACTIVE")
        assert WINDOW_START <= row["registration_date"] <= WINDOW_END
    assert len(ctx.log_buffer) == 0


def test_config_gate_disables_dirty_even_when_requested(clean_config, make_ctx):
    ctx = make_ctx(clean_config, dirty=True)  # dirty requested but master switch off
    assert ctx.dirty is False
    assert ctx.hit("null_values") is False
    build_customer_rows(ctx, 0, 50)
    assert len(ctx.log_buffer) == 0


# ---------------------------------------------------------------------------
# Dirty path (all rates 1.0 -> deterministic corruption + logging)
# ---------------------------------------------------------------------------
def test_dirty_rows_log_every_discrepancy_with_severity(dirty_config, make_ctx):
    ctx = make_ctx(dirty_config, seed_key="customers")
    build_customer_rows(ctx, 0, 100)
    logged = ctx.log_buffer._rows
    assert logged, "rate-1.0 discrepancies must be logged"
    types = {entry["discrepancy_type"] for entry in logged}
    assert types <= set(DISCREPANCY_TYPES)
    assert {"null_values", "incorrect_formats"} <= types
    for entry in logged:
        assert entry["severity"] == SEVERITY[entry["discrepancy_type"]]
        assert entry["generation_batch_id"] == "pytest-batch"
        assert entry["source_dataset"] == "customers"


# ---------------------------------------------------------------------------
# TimestampSampler
# ---------------------------------------------------------------------------
def test_timestamp_sampler_stays_inside_historical_window(clean_config):
    sampler = TimestampSampler(clean_config["historical"])
    rng = random.Random(3)
    stamps = [sampler.sample(rng) for _ in range(200)]
    assert all(WINDOW_START <= stamp.date() <= WINDOW_END for stamp in stamps)


def test_timestamp_sampler_is_reproducible(clean_config):
    sampler_a = TimestampSampler(clean_config["historical"])
    sampler_b = TimestampSampler(clean_config["historical"])
    rng_a, rng_b = random.Random(11), random.Random(11)
    a = [sampler_a.sample(rng_a) for _ in range(50)]
    b = [sampler_b.sample(rng_b) for _ in range(50)]
    assert a == b


def test_timestamp_sampler_patterns_are_optional():
    hist = {
        "historical_start_date": HIST_START,
        "historical_end_date": HIST_END,
        "enable_seasonality": False,
        "enable_weekend_patterns": False,
        "enable_festive_patterns": False,
    }
    sampler = TimestampSampler(hist)
    rng = random.Random(5)
    assert all(WINDOW_START <= sampler.sample(rng).date() <= WINDOW_END for _ in range(100))


# ---------------------------------------------------------------------------
# GenerationContext FK pools
# ---------------------------------------------------------------------------
def test_context_pick_draws_from_attached_pools(clean_config, make_ctx):
    ctx = make_ctx(clean_config)
    ctx.pools["customers"] = ["CUST0000001", "CUST0000002"]
    assert ctx.pick("customers") in ctx.pools["customers"]
    with pytest.raises(ValueError):
        ctx.pick("orders")  # pool not attached
