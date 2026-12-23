"""Unit tests: discrepancy rate bookkeeping, log buffer, bad-format helpers."""
from __future__ import annotations

import random
import re
import uuid

import pytest

from common.discrepancy_generator import (
    DISCREPANCY_TYPES,
    SEVERITY,
    DiscrepancyBuffer,
    DiscrepancyGenerator,
    bad_email,
    bad_phone,
    bad_price_text,
)

VALID_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
CLEAN_PHONE = re.compile(r"^\+\d{1,2} \d{5} \d{5}$")


def _generator(enabled: bool, rate: float) -> DiscrepancyGenerator:
    config = {
        "project": {"enable_data_discrepancies": enabled},
        "discrepancies": {"null_values": {"enabled": True, "rate": rate}},
    }
    return DiscrepancyGenerator(config)


# ---------------------------------------------------------------------------
# DiscrepancyGenerator: rate bookkeeping
# ---------------------------------------------------------------------------
def test_disabled_master_switch_disables_everything():
    gen = _generator(enabled=False, rate=0.5)
    assert gen.is_enabled("null_values") is False
    assert gen.rate("null_values") == 0.0
    assert gen.hit("null_values", random.Random(1)) is False


def test_rate_one_always_hits_and_rate_zero_never_does():
    always = _generator(enabled=True, rate=1.0)
    never = _generator(enabled=True, rate=0.0)
    rng = random.Random(1)
    assert all(always.hit("null_values", rng) for _ in range(100))
    assert not any(never.hit("null_values", rng) for _ in range(100))


def test_configured_rate_is_reflected_when_enabled():
    assert _generator(enabled=True, rate=0.35).rate("null_values") == 0.35


def test_every_discrepancy_type_has_a_default_severity():
    for dtype in DISCREPANCY_TYPES:
        assert dtype in SEVERITY


# ---------------------------------------------------------------------------
# DiscrepancyBuffer: offline (no Spark) behaviour
# ---------------------------------------------------------------------------
def test_buffer_collects_rows_without_spark_and_refuses_to_flush():
    buffer = DiscrepancyBuffer()
    buffer.add("customers", 42, "null_values", "email is missing")
    buffer.add("customers", "43", "conflicting_updates", "late update", severity="HIGH")
    assert len(buffer) == 2
    assert buffer.total_logged == 0  # nothing persisted without attach()
    with pytest.raises(RuntimeError):
        buffer.flush()
    assert len(buffer) == 2  # failed flush must not drop buffered rows


def test_buffer_row_shape_and_defaults():
    buffer = DiscrepancyBuffer()
    buffer.add("customers", 42, "null_values", "x" * 2_000)
    row = buffer._rows[0]
    assert row["record_id"] == "42"  # coerced to str
    assert row["severity"] == SEVERITY["null_values"]  # default from the severity map
    assert row["generation_batch_id"] is None
    assert len(row["discrepancy_description"]) == 1_000  # truncated at 1000 chars
    uuid.UUID(row["discrepancy_id"])  # valid uuid


# ---------------------------------------------------------------------------
# Bad-format helpers: must fail the checks a Silver layer would apply
# ---------------------------------------------------------------------------
def test_bad_email_always_fails_standard_validation():
    for seed in range(50):
        assert VALID_EMAIL.fullmatch(bad_email(random.Random(seed))) is None


def test_bad_phone_never_matches_clean_format():
    for seed in range(50):
        assert CLEAN_PHONE.fullmatch(bad_phone(random.Random(seed))) is None


def test_bad_price_text_is_not_a_single_decimal():
    for seed in range(50):
        text = bad_price_text(random.Random(seed))
        assert text.count(".") >= 2  # e.g. '29.99.5'
        with pytest.raises(ValueError):
            float(text)
