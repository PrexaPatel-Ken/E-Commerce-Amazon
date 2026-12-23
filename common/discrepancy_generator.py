"""Intentional data discrepancy generation for the E-Commerce Data Generation Platform.

Clean reference datasets are generated first; dirty ``source_*`` variants get
controlled imperfections (nulls, duplicates, invalid FKs, bad formats, invalid
business values, late-arriving records, conflicting updates) at rates driven
entirely by the ``discrepancies`` section of the central config.yaml.

Every introduced discrepancy is logged to ``generation_discrepancy_log``.
Discrepant records are NEVER repaired or removed - they are preserved exactly
as generated so a future Silver layer can practise real data cleansing.
"""
from __future__ import annotations

import logging
import random
import string
import uuid
from typing import Optional

from common.audit_logger import utcnow

logger = logging.getLogger(__name__)

DISCREPANCY_TYPES = [
    "null_values",
    "duplicate_records",
    "invalid_foreign_keys",
    "incorrect_formats",
    "invalid_business_values",
    "late_arriving_records",
    "conflicting_updates",
]

# Default severity per discrepancy type (informational; used in the log)
SEVERITY = {
    "null_values": "LOW",
    "duplicate_records": "MEDIUM",
    "invalid_foreign_keys": "HIGH",
    "incorrect_formats": "MEDIUM",
    "invalid_business_values": "MEDIUM",
    "late_arriving_records": "LOW",
    "conflicting_updates": "HIGH",
}


class DiscrepancyGenerator:
    """Rate bookkeeping for the seven configurable discrepancy types."""

    def __init__(self, config: dict):
        project = config.get("project", {})
        self.enabled = bool(project.get("enable_data_discrepancies", False))
        self.specs = config.get("discrepancies", {})

    def is_enabled(self, dtype: str) -> bool:
        spec = self.specs.get(dtype, {})
        return self.enabled and bool(spec.get("enabled", False))

    def rate(self, dtype: str) -> float:
        if not self.is_enabled(dtype):
            return 0.0
        return float(self.specs.get(dtype, {}).get("rate", 0.0))

    def hit(self, dtype: str, rng: random.Random) -> bool:
        """Deterministic-rng Bernoulli draw for a discrepancy type."""
        rate = self.rate(dtype)
        return rate > 0.0 and rng.random() < rate


class DiscrepancyBuffer:
    """Buffers discrepancy log rows and flushes them to the Delta log table.

    Keeps driver memory bounded: rows are flushed to
    ``generation_discrepancy_log`` every FLUSH_THRESHOLD entries and at the
    end of every generation batch.
    """

    FLUSH_THRESHOLD = 10_000

    def __init__(self):
        self._rows: list = []
        self._spark = None
        self._storage = None
        self.total_logged = 0

    def attach(self, spark, storage) -> None:
        """Bind the spark session + storage so flush() can write to Delta."""
        self._spark = spark
        self._storage = storage

    def add(
        self,
        source_dataset: str,
        record_id: str,
        dtype: str,
        description: str,
        batch_id: Optional[str] = None,
        severity: Optional[str] = None,
    ) -> None:
        self._rows.append(
            {
                "discrepancy_id": str(uuid.uuid4()),
                "source_dataset": source_dataset,
                "record_id": str(record_id),
                "discrepancy_type": dtype,
                "discrepancy_description": str(description)[:1000],
                "generated_timestamp": utcnow(),
                "severity": severity or SEVERITY.get(dtype, "MEDIUM"),
                "generation_batch_id": batch_id,
            }
        )
        if len(self._rows) >= self.FLUSH_THRESHOLD:
            self.flush()

    def flush(self) -> int:
        """Persist buffered rows; returns the number of rows written."""
        if not self._rows:
            return 0
        if self._spark is None or self._storage is None:
            raise RuntimeError("DiscrepancyBuffer.attach(spark, storage) was never called")
        schema = self._storage.schema_for("generation_discrepancy_log")
        df = self._spark.createDataFrame(self._rows, schema=schema)
        df.write.mode("append").saveAsTable(
            self._storage.audit_table("generation_discrepancy_log")
        )
        written = len(self._rows)
        self.total_logged += written
        self._rows = []
        return written

    def __len__(self) -> int:
        return len(self._rows)


# ---------------------------------------------------------------------------
# Bad-format helpers used by the dataset row builders
# ---------------------------------------------------------------------------
def bad_email(rng: random.Random) -> str:
    """A malformed e-mail that fails standard format validation."""
    variants = [
        f"{rng.choice(['ann', 'bob', 'cat'])}.at.domain.com",      # missing @
        f"{rng.choice(['ann', 'bob'])}@@no-domain",               # double @
        f"user{rng.randint(10, 99)} @example.com",                # space
        f"@missing-local.example.com",                            # no local part
    ]
    return rng.choice(variants)


def bad_phone(rng: random.Random) -> str:
    """A malformed phone number (wrong length / separators)."""
    return rng.choice(["12-345", "+1-800-CALL-NOW-XYZ", "000", "12345678901234567890"])


def bad_price_text(rng: random.Random) -> str:
    """Text-formatted price, e.g. '29.99.5' - fails DOUBLE parsing semantics."""
    return f"{rng.randint(10, 999)}.{rng.randint(10, 99)}.{rng.randint(0, 9)}"
