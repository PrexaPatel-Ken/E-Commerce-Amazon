"""Source-data validation utilities (read-only checks; NEVER repairs data).

Used by notebook 10 (discrepancy summary) and the final validation step to
measure ACTUAL discrepancy rates against the configured targets.
"""
from __future__ import annotations

import logging
from typing import Dict, List, Tuple

from pyspark.sql.types import StringType

logger = logging.getLogger(__name__)


def table_count(spark, table: str) -> int:
    return spark.table(table).count()


def pk_uniqueness(spark, table: str, key_col: str) -> Dict[str, int]:
    """Total rows, distinct keys, and duplicate-key count for a table."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS total, COUNT(DISTINCT `{key_col}`) AS distinct_keys
        FROM {table}
        """
    ).collect()[0]
    total, distinct = int(result["total"]), int(result["distinct_keys"])
    return {"total": total, "distinct": distinct, "duplicates": total - distinct}


def null_counts(spark, table: str, cols: List[str]) -> Dict[str, int]:
    """Count of NULL values per column (empty string counted for strings only).

    The ``= ''`` comparison is valid only for string columns - comparing a
    DOUBLE/DATE column to '' raises CAST_INVALID_INPUT - so non-string
    columns are checked with a plain ``IS NULL``.
    """
    types = {f.name: f.dataType for f in spark.table(table).schema.fields}

    def _expr(c: str) -> str:
        if c not in types or not isinstance(types[c], StringType):
            return f"SUM(CASE WHEN `{c}` IS NULL THEN 1 ELSE 0 END) AS `{c}`"
        return f"SUM(CASE WHEN `{c}` IS NULL OR `{c}` = '' THEN 1 ELSE 0 END) AS `{c}`"

    expressions = ", ".join(_expr(c) for c in cols)
    row = spark.sql(f"SELECT {expressions} FROM {table}").collect()[0].asDict()
    return {c: int(v) for c, v in row.items()}


def invalid_fk_count(spark, child_table: str, child_col: str, parent_table: str, parent_col: str) -> int:
    """Rows in child whose FK value does not exist in the parent (anti join)."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS invalid
        FROM {child_table} c
        LEFT ANTI JOIN {parent_table} p
          ON c.`{child_col}` = p.`{parent_col}`
        WHERE c.`{child_col}` IS NOT NULL
        """
    ).collect()[0]
    return int(result["invalid"])


def value_not_in_count(spark, table: str, col: str, allowed: List[str]) -> int:
    """Rows whose value is outside the allowed domain (NULL excluded)."""
    allowed_sql = ", ".join(f"'{v}'" for v in allowed)
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS bad
        FROM {table}
        WHERE `{col}` IS NOT NULL AND `{col}` NOT IN ({allowed_sql})
        """
    ).collect()[0]
    return int(result["bad"])


def bad_email_count(spark, table: str, col: str = "email") -> int:
    """Non-null emails that fail a basic local@domain format check."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS bad
        FROM {table}
        WHERE `{col}` IS NOT NULL
          AND `{col}` NOT RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{{2,}}$'
        """
    ).collect()[0]
    return int(result["bad"])


def range_violation_count(spark, table: str, col: str, low: float, high: float) -> int:
    """Rows with a non-null numeric value outside [low, high]."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS bad
        FROM {table}
        WHERE `{col}` IS NOT NULL AND (`{col}` < {low} OR `{col}` > {high})
        """
    ).collect()[0]
    return int(result["bad"])


def column_cross_violation_count(spark, table: str, earlier: str, later: str) -> int:
    """Rows where ``later`` timestamp is strictly before ``earlier``."""
    result = spark.sql(
        f"""
        SELECT COUNT(*) AS bad
        FROM {table}
        WHERE `{earlier}` IS NOT NULL AND `{later}` IS NOT NULL
          AND `{later}` < `{earlier}`
        """
    ).collect()[0]
    return int(result["bad"])


def summary_for_table(spark, table: str) -> int:
    """Convenience: row count used across validation notebooks."""
    return table_count(spark, table)
