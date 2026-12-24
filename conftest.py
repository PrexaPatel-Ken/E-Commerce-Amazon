"""Pytest bootstrap: repo-root import path + shared fixtures.

Imported automatically by pytest before collecting ``tests/``. The explicit
sys.path insertion mirrors the notebook bootstrap so ``import common`` works
no matter which directory pytest is invoked from (CI runs ``pytest tests``).
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

# Make repo-root packages (common, batch, ...) importable. Must precede the
# project imports below, hence the noqa on each.
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from common.data_generator_utils import GenerationContext  # noqa: E402
from common.discrepancy_generator import DISCREPANCY_TYPES, DiscrepancyBuffer  # noqa: E402

# Historical window mirrors config/config.yaml (2026-01-01 .. 2026-12-31).
HIST_START = "2026-01-01"
HIST_END = "2026-12-31"


def make_config(*, discrepancies_enabled: bool = False, rates: dict | None = None, seed: int = 42) -> dict:
    """Minimal in-memory config satisfying the GenerationContext contract.

    Mirrors the shapes config_loader returns: ``project`` (seed + master
    discrepancy switch), ``historical`` (window + pattern switches), and the
    ``discrepancies`` rate book (one spec per documented type).
    """
    rates = rates or {}
    return {
        "project": {
            "random_seed": seed,
            "enable_data_discrepancies": discrepancies_enabled,
        },
        "historical": {
            "historical_start_date": HIST_START,
            "historical_end_date": HIST_END,
            "enable_seasonality": True,
            "enable_weekend_patterns": True,
            "enable_festive_patterns": True,
        },
        "discrepancies": {
            dtype: {"enabled": discrepancies_enabled, "rate": rates.get(dtype, 0.0)}
            for dtype in DISCREPANCY_TYPES
        },
    }


def all_rates_one() -> dict:
    """Every discrepancy type enabled at rate 1.0 (fully deterministic dirty path)."""
    return {dtype: 1.0 for dtype in DISCREPANCY_TYPES}


@pytest.fixture
def clean_config() -> dict:
    return make_config()


@pytest.fixture
def dirty_config() -> dict:
    return make_config(discrepancies_enabled=True, rates=all_rates_one())


@pytest.fixture
def make_ctx():
    """Factory: a GenerationContext with batch id + discrepancy buffer attached."""

    def _make(config: dict, seed_key: str = "customers", batch_seq: int = 0, dirty: bool = True) -> GenerationContext:
        ctx = GenerationContext(config, seed_key, batch_seq, dirty=dirty)
        ctx.batch_id = "pytest-batch"
        ctx.log_buffer = DiscrepancyBuffer()
        return ctx

    return _make
