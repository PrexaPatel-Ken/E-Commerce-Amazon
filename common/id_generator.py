"""Deterministic, dataset-scoped ID generation for the E-Commerce Data Generation Platform.

Business identifiers are stable and index-based (CUST0000001, PROD0000001, ...)
so cross-dataset relationships can be validated. Event identifiers are UUIDs.
Per-dataset random seeds are derived deterministically from the central
``project.random_seed`` so generation is reproducible.
"""
from __future__ import annotations

import hashlib
import random
import string
import uuid


def dataset_seed(base_seed: int, dataset_name: str, salt: int = 0) -> int:
    """Return a deterministic 32-bit seed derived from the base seed + dataset name (+ salt)."""
    digest = hashlib.md5(f"{base_seed}:{dataset_name}:{salt}".encode()).hexdigest()
    return int(digest[:8], 16)


# ---------------------------------------------------------------------------
# Stable, index-based business identifiers
# ---------------------------------------------------------------------------
def customer_id(i: int) -> str:
    return f"CUST{i:07d}"


def product_id(i: int) -> str:
    return f"PROD{i:07d}"


def vendor_id(i: int) -> str:
    return f"VEND{i:07d}"


def order_id(i: int) -> str:
    return f"ORD{i:07d}"


def transaction_id(i: int) -> str:
    return f"TXN{i:07d}"


def shipment_id(i: int) -> str:
    return f"SHIP{i:07d}"


def catalog_id(i: int) -> str:
    return f"CAT{i:07d}"


def inventory_id(i: int) -> str:
    return f"INV{i:07d}"


def offer_id(i: int) -> str:
    return f"OFFR{i:07d}"


def coupon_id(i: int) -> str:
    return f"CPN{i:07d}"


def wishlist_event_id(i: int) -> str:
    return f"WISH{i:07d}"


def change_id(i: int) -> str:
    return f"CHG{i:07d}"


def event_id() -> str:
    """Unique event identifier (UUID), matching real eventing systems."""
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# Random-formatted identifiers
# ---------------------------------------------------------------------------
def tracking_id(rng: random.Random) -> str:
    """Courier tracking number, e.g. TRK7F3K9Q2XA."""
    body = "".join(rng.choices(string.ascii_uppercase + string.digits, k=10))
    return f"TRK{body}"


_CODE_WORDS = ["SAVE", "FEST", "MEGA", "FLASH", "FIRST", "EXTRA", "HOLIDAY", "BIG"]


def coupon_code(i: int, rng: random.Random) -> str:
    """Human-looking coupon code, e.g. FEST25X7."""
    suffix = "".join(rng.choices(string.ascii_uppercase + string.digits, k=5))
    return f"{rng.choice(_CODE_WORDS)}{i:03d}{suffix}"


def invalid_id(prefix: str) -> str:
    """Guaranteed-invalid foreign key value (outside every generated ID range)."""
    return f"{prefix}9999999"
