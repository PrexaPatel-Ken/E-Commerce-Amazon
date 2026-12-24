"""Data-quality checks over generated sample data (notebook 09 semantics).

Clean reference rows must pass every check a Silver layer would apply; the
intentional-discrepancy path (all rates 1.0, fully deterministic) must be
DETECTABLE by those same checks - proving the platform delivers the
imperfections it promises, exactly once and exactly logged.
"""
from __future__ import annotations

import re
from datetime import date

import pytest

from batch.vendor_generator import VENDOR_STATUS_TYPOS, build_vendor_rows
from common.data_generator_utils import (
    CUSTOMER_TYPES,
    STOCK_STATUS_TYPOS,
    build_customer_rows,
    build_product_rows,
)
from conftest import HIST_END, all_rates_one, make_config

VALID_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
VALID_PHONE = re.compile(r"^\+\d{1,2} \d{5} \d{5}$")
WINDOW_END = date.fromisoformat(HIST_END)


# ---------------------------------------------------------------------------
# Clean samples: no nulls, unique keys, valid formats and domains
# ---------------------------------------------------------------------------
@pytest.fixture
def clean_customers(make_ctx) -> list:
    ctx = make_ctx(make_config(), seed_key="customers")
    return build_customer_rows(ctx, 0, 200)


def test_clean_sample_has_no_nulls_in_mandatory_fields(clean_customers):
    mandatory = ("customer_id", "customer_name", "email", "city", "state", "country", "registration_date")
    for row in clean_customers:
        for field in mandatory:
            assert row[field] is not None, f"null {field} in clean reference data"


def test_clean_sample_keys_and_formats(clean_customers):
    ids = [row["customer_id"] for row in clean_customers]
    assert len(ids) == len(set(ids))  # primary keys unique
    for row in clean_customers:
        assert VALID_EMAIL.fullmatch(row["email"])
        assert VALID_PHONE.fullmatch(row["phone_number"])
        assert row["customer_type"] in CUSTOMER_TYPES
        assert row["registration_date"] <= WINDOW_END


# ---------------------------------------------------------------------------
# Dirty samples (all rates 1.0): every discrepancy family is detectable
# ---------------------------------------------------------------------------
@pytest.fixture
def dirty_customers(make_ctx) -> list:
    ctx = make_ctx(make_config(discrepancies_enabled=True, rates=all_rates_one()), seed_key="customers")
    return build_customer_rows(ctx, 0, 200)


def test_dirty_sample_nulls_are_detectable(dirty_customers):
    # At rate 1.0 the null_values branch fires for every row: city/state nulled
    assert all(row["city"] is None and row["state"] is None for row in dirty_customers)


def test_dirty_sample_bad_formats_are_detectable(dirty_customers):
    # incorrect_formats overwrites the email with a malformed variant
    assert all(
        row["email"] is None or VALID_EMAIL.fullmatch(row["email"]) is None
        for row in dirty_customers
    )


def test_dirty_sample_invalid_business_values_are_detectable(dirty_customers):
    # registration_date pushed into the future (beyond the historical window)
    assert all(row["registration_date"] > WINDOW_END for row in dirty_customers)


def test_dirty_sample_conflicting_updates_are_detectable(dirty_customers):
    # updated_at moved to BEFORE registration_date
    assert all(row["updated_at"].date() < row["registration_date"] for row in dirty_customers)


def test_dirty_products_violate_clean_business_rules(make_ctx):
    ctx = make_ctx(make_config(discrepancies_enabled=True, rates=all_rates_one()), seed_key="products")
    rows = build_product_rows(ctx, 0, 100)
    assert all(row["product_name"] is None for row in rows)  # nulled by null_values
    assert all(row["category"] is None and row["subcategory"] is None for row in rows)
    assert all(row["price"] <= 0 for row in rows)  # negative or zero price
    assert all(row["rating"] > 5.0 for row in rows)  # outside the 1-5 range
    assert all(row["stock_status"] in STOCK_STATUS_TYPOS for row in rows)


def test_dirty_vendors_violate_clean_business_rules(make_ctx):
    ctx = make_ctx(make_config(discrepancies_enabled=True, rates=all_rates_one()), seed_key="vendors")
    rows = build_vendor_rows(ctx, 0, 50)
    # email nulled, and the re-format branch skips None emails (guard)
    assert all(row["email"] is None for row in rows)
    assert all(row["city"] is None and row["state"] is None for row in rows)
    assert all(row["vendor_status"] in VENDOR_STATUS_TYPOS for row in rows)
    assert all(row["registration_date"] > WINDOW_END for row in rows)


# ---------------------------------------------------------------------------
# Count checks: builders return exactly what was requested
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("builder,seed_key,total", [
    (build_customer_rows, "customers", 137),
    (build_product_rows, "products", 91),
    (build_vendor_rows, "vendors", 53),
])
def test_builders_return_exact_row_counts(builder, seed_key, total, make_ctx):
    ctx = make_ctx(make_config(), seed_key=seed_key)
    assert len(builder(ctx, 0, total)) == total
