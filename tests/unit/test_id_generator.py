"""Unit tests: deterministic identifiers and per-dataset seeds."""
from __future__ import annotations

import random
import re
import uuid

import pytest

from common import id_generator

STABLE_IDS = [
    (id_generator.customer_id, "CUST"),
    (id_generator.product_id, "PROD"),
    (id_generator.vendor_id, "VEND"),
    (id_generator.order_id, "ORD"),
    (id_generator.transaction_id, "TXN"),
    (id_generator.shipment_id, "SHIP"),
    (id_generator.catalog_id, "CAT"),
    (id_generator.inventory_id, "INV"),
    (id_generator.offer_id, "OFFR"),
    (id_generator.coupon_id, "CPN"),
    (id_generator.wishlist_event_id, "WISH"),
    (id_generator.change_id, "CHG"),
]


@pytest.mark.parametrize("fmt,prefix", STABLE_IDS, ids=[prefix for _, prefix in STABLE_IDS])
def test_stable_id_format(fmt, prefix):
    assert fmt(1) == f"{prefix}0000001"
    assert fmt(42) == f"{prefix}0000042"
    assert fmt(9_999_999) == f"{prefix}9999999"


def test_stable_ids_are_unique_per_index():
    ids = [id_generator.customer_id(i) for i in range(1_000)]
    assert len(set(ids)) == 1_000


def test_invalid_id_sentinel_is_outside_every_valid_range():
    assert id_generator.invalid_id("PROD") == "PROD9999999"
    pool = {id_generator.product_id(i) for i in range(10_000)}
    assert id_generator.invalid_id("PROD") not in pool


def test_dataset_seed_is_deterministic_and_scoped():
    seed = id_generator.dataset_seed(42, "customers")
    assert seed == id_generator.dataset_seed(42, "customers")  # deterministic
    assert seed != id_generator.dataset_seed(42, "orders")  # dataset-scoped
    assert seed != id_generator.dataset_seed(42, "customers", salt=1)  # salt matters
    assert 0 <= seed < 2**32


def test_event_ids_are_unique_valid_uuids():
    first, second = id_generator.event_id(), id_generator.event_id()
    uuid.UUID(first)  # raises ValueError if malformed
    assert first != second


def test_tracking_id_format():
    value = id_generator.tracking_id(random.Random(7))
    assert re.fullmatch(r"TRK[A-Z0-9]{10}", value)


def test_coupon_code_format():
    code = id_generator.coupon_code(25, random.Random(7))
    assert re.fullmatch(r"(?:SAVE|FEST|MEGA|FLASH|FIRST|EXTRA|HOLIDAY|BIG)\d{3}[A-Z0-9]{5}", code)
