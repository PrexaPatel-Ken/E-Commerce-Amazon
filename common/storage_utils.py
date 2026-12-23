"""Persistent storage utilities for the E-Commerce Data Generation Platform.

Creates and manages:
- Unity Catalog schemas (source + audit) with automatic fallback to
  ``<catalog>.default`` when schema creation is unavailable (Free Edition safe)
- a managed UC volume holding generation checkpoints and the simulated
  streaming topic (JSONL files)
- every clean reference, dirty source, and audit Delta table
- JSON generation checkpoints with atomic writes for restartability

All names and paths derive from the central config.yaml (storage section).
"""
from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict, List

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import config_loader

logger = logging.getLogger(__name__)


def _f(name: str, dtype) -> StructField:
    return StructField(name, dtype(), True)


def _meta() -> List[StructField]:
    """Common ingestion metadata columns appended to every source table."""
    return [
        _f("ingestion_timestamp", TimestampType),
        _f("processing_timestamp", TimestampType),
        _f("generation_batch_id", StringType),
    ]


def _schema(*fields: StructField) -> StructType:
    return StructType(list(fields))


# ---------------------------------------------------------------------------
# Dirty SOURCE table schemas (physical name = source_table_prefix + key)
# ---------------------------------------------------------------------------
SOURCE_SCHEMAS: Dict[str, StructType] = {
    "customers": _schema(
        _f("customer_id", StringType), _f("customer_name", StringType),
        _f("email", StringType), _f("phone_number", StringType),
        _f("city", StringType), _f("state", StringType), _f("country", StringType),
        _f("customer_type", StringType), _f("registration_date", DateType),
        _f("updated_at", TimestampType), *_meta(),
    ),
    "products": _schema(
        _f("product_id", StringType), _f("product_name", StringType),
        _f("category", StringType), _f("subcategory", StringType),
        _f("brand", StringType), _f("price", DoubleType), _f("rating", DoubleType),
        _f("stock_status", StringType), _f("created_at", TimestampType),
        _f("updated_at", TimestampType), *_meta(),
    ),
    "vendors": _schema(
        _f("vendor_id", StringType), _f("vendor_name", StringType),
        _f("email", StringType), _f("city", StringType), _f("state", StringType),
        _f("country", StringType), _f("registration_date", DateType),
        _f("vendor_status", StringType), *_meta(),
    ),
    "orders_events": _schema(
        _f("event_id", StringType), _f("order_id", StringType),
        _f("customer_id", StringType), _f("product_id", StringType),
        _f("quantity", IntegerType), _f("order_amount", DoubleType),
        _f("order_status", StringType), _f("order_timestamp", TimestampType),
        _f("event_timestamp", TimestampType), *_meta(),
    ),
    "transactions_events": _schema(
        _f("event_id", StringType), _f("transaction_id", StringType),
        _f("order_id", StringType), _f("customer_id", StringType),
        _f("transaction_amount", DoubleType), _f("payment_method", StringType),
        _f("payment_status", StringType), _f("transaction_timestamp", TimestampType),
        _f("event_timestamp", TimestampType), *_meta(),
    ),
    "wishlist_events": _schema(
        _f("event_id", StringType), _f("wishlist_event_id", StringType),
        _f("customer_id", StringType), _f("product_id", StringType),
        _f("activity_type", StringType), _f("event_timestamp", TimestampType),
        *_meta(),
    ),
    "shipments_events": _schema(
        _f("event_id", StringType), _f("shipment_id", StringType),
        _f("order_id", StringType), _f("customer_id", StringType),
        _f("tracking_id", StringType), _f("shipment_status", StringType),
        _f("shipment_timestamp", TimestampType), _f("event_timestamp", TimestampType),
        *_meta(),
    ),
    "shipments": _schema(
        _f("shipment_id", StringType), _f("order_id", StringType),
        _f("customer_id", StringType), _f("tracking_id", StringType),
        _f("shipment_status", StringType), _f("delivery_date", DateType),
        _f("created_at", TimestampType), _f("updated_at", TimestampType), *_meta(),
    ),
    "shipment_cdc_events": _schema(
        _f("change_id", StringType), _f("shipment_id", StringType),
        _f("operation", StringType), _f("old_status", StringType),
        _f("new_status", StringType), _f("old_tracking_id", StringType),
        _f("new_tracking_id", StringType), _f("event_timestamp", TimestampType),
        _f("event_sequence", LongType), *_meta(),
    ),
    "products_api": _schema(
        _f("product_id", StringType), _f("product_name", StringType),
        _f("category", StringType), _f("brand", StringType), _f("price", DoubleType),
        _f("rating", DoubleType), _f("stock_status", StringType),
        _f("created_at", TimestampType), _f("updated_at", TimestampType),
        _f("extraction_timestamp", TimestampType), *_meta(),
    ),
    "customers_api": _schema(
        _f("customer_id", StringType), _f("customer_name", StringType),
        _f("email", StringType), _f("city", StringType), _f("state", StringType),
        _f("customer_type", StringType), _f("registration_date", DateType),
        _f("updated_at", TimestampType), _f("extraction_timestamp", TimestampType),
        *_meta(),
    ),
    "vendor_catalog": _schema(
        _f("catalog_id", StringType), _f("vendor_id", StringType),
        _f("product_id", StringType), _f("product_name", StringType),
        _f("category", StringType), _f("price", DoubleType), *_meta(),
    ),
    "inventory": _schema(
        _f("inventory_id", StringType), _f("vendor_id", StringType),
        _f("product_id", StringType), _f("available_quantity", IntegerType),
        _f("reserved_quantity", IntegerType), _f("last_updated", TimestampType), *_meta(),
    ),
    "vendor_offers": _schema(
        _f("offer_id", StringType), _f("vendor_id", StringType),
        _f("product_id", StringType), _f("discount_percentage", DoubleType),
        _f("start_date", DateType), _f("end_date", DateType),
        _f("offer_status", StringType), *_meta(),
    ),
    "coupons": _schema(
        _f("coupon_id", StringType), _f("coupon_code", StringType),
        _f("discount_percentage", DoubleType), _f("minimum_order_amount", DoubleType),
        _f("expiry_date", DateType), _f("coupon_status", StringType), *_meta(),
    ),
}

# ---------------------------------------------------------------------------
# CLEAN reference table schemas (no ingestion metadata - reference quality)
# ---------------------------------------------------------------------------
REF_SCHEMAS: Dict[str, StructType] = {
    "customers": _schema(
        _f("customer_id", StringType), _f("customer_name", StringType),
        _f("email", StringType), _f("phone_number", StringType),
        _f("city", StringType), _f("state", StringType), _f("country", StringType),
        _f("customer_type", StringType), _f("registration_date", DateType),
        _f("updated_at", TimestampType),
    ),
    "products": _schema(
        _f("product_id", StringType), _f("product_name", StringType),
        _f("category", StringType), _f("subcategory", StringType),
        _f("brand", StringType), _f("price", DoubleType), _f("rating", DoubleType),
        _f("stock_status", StringType), _f("created_at", TimestampType),
        _f("updated_at", TimestampType),
    ),
    "vendors": _schema(
        _f("vendor_id", StringType), _f("vendor_name", StringType),
        _f("email", StringType), _f("city", StringType), _f("state", StringType),
        _f("country", StringType), _f("registration_date", DateType),
        _f("vendor_status", StringType),
    ),
}

# ---------------------------------------------------------------------------
# Audit table schemas (stored in the configured audit schema)
# ---------------------------------------------------------------------------
AUDIT_SCHEMAS: Dict[str, StructType] = {
    "data_generation_audit": _schema(
        _f("generation_batch_id", StringType), _f("dataset_name", StringType),
        _f("source_type", StringType), _f("requested_record_count", LongType),
        _f("generated_record_count", LongType), _f("ingested_record_count", LongType),
        _f("discrepancy_record_count", LongType),
        _f("generation_start_timestamp", TimestampType),
        _f("generation_end_timestamp", TimestampType), _f("generation_status", StringType),
        _f("error_message", StringType),
    ),
    "generation_discrepancy_log": _schema(
        _f("discrepancy_id", StringType), _f("source_dataset", StringType),
        _f("record_id", StringType), _f("discrepancy_type", StringType),
        _f("discrepancy_description", StringType), _f("generated_timestamp", TimestampType),
        _f("severity", StringType), _f("generation_batch_id", StringType),
    ),
    "streaming_generation_checkpoint": _schema(
        _f("checkpoint_id", StringType), _f("batch_sequence", LongType),
        _f("events_in_batch", LongType), _f("cumulative_events", LongType),
        _f("last_batch_counts", StringType), _f("last_successful_write", TimestampType),
        _f("generation_status", StringType), _f("updated_at", TimestampType),
    ),
    "cdc_generation_checkpoint": _schema(
        _f("checkpoint_id", StringType), _f("batch_sequence", LongType),
        _f("events_in_batch", LongType), _f("cumulative_events", LongType),
        _f("last_successful_write", TimestampType), _f("generation_status", StringType),
        _f("updated_at", TimestampType),
    ),
    "api_extraction_audit": _schema(
        _f("extraction_id", StringType), _f("api_name", StringType),
        _f("page_number", LongType), _f("records_extracted", LongType),
        _f("updated_since", StringType), _f("extraction_timestamp", TimestampType),
        _f("status", StringType), _f("error_message", StringType),
    ),
}

_TYPE_DDL = {
    StringType: "STRING",
    DoubleType: "DOUBLE",
    IntegerType: "INT",
    LongType: "BIGINT",
    TimestampType: "TIMESTAMP",
    DateType: "DATE",
}


class StorageUtils:
    """Schema, volume, table, and checkpoint management."""

    def __init__(self, spark, config: Dict[str, Any]):
        self.spark = spark
        self.config = config
        storage = config["storage"]
        self.catalog: str = storage["catalog_name"]
        self.schema_name: str = storage["schema_name"]
        self.audit_schema_name: str = storage["audit_schema"]
        self.volume_name: str = storage["volume_name"]
        self.prefix: str = storage["source_table_prefix"]
        self.checkpoint_rel: str = storage["checkpoint_base_path"]
        self.partition_columns: Dict[str, List[str]] = storage.get("partition_columns") or {}
        self._volume_ok = False
        # Prefix-aware flat schema registry (physical base name -> StructType)
        self._schemas: Dict[str, StructType] = {}
        for key, schema in SOURCE_SCHEMAS.items():
            self._schemas[f"{self.prefix}{key}"] = schema
        for key, schema in REF_SCHEMAS.items():
            self._schemas[f"ref_{key}"] = schema
        for name, schema in AUDIT_SCHEMAS.items():
            self._schemas[name] = schema

    # ------------------------------------------------------------ table names
    def source_base(self, key: str) -> str:
        return f"{self.prefix}{key}"

    def source_table(self, key: str) -> str:
        return f"{self.catalog}.{self.schema_name}.{self.prefix}{key}"

    def ref_table(self, key: str) -> str:
        return f"{self.catalog}.{self.schema_name}.ref_{key}"

    def audit_table(self, name: str) -> str:
        return f"{self.catalog}.{self.audit_schema_name}.{name}"

    def schema_for(self, physical_name: str) -> StructType:
        if physical_name not in self._schemas:
            raise KeyError(f"Unknown table schema '{physical_name}'")
        return self._schemas[physical_name]

    # -------------------------------------------------------- environment setup
    def _schema_exists(self, name: str) -> bool:
        try:
            rows = self.spark.sql(f"SHOW SCHEMAS IN `{self.catalog}`").collect()
            return any(row[0] == name for row in rows)
        except Exception:  # noqa: BLE001
            return False

    def ensure_schemas(self) -> None:
        """Create source + audit schemas; fall back to <catalog>.default on failure."""
        for schema in (self.schema_name, self.audit_schema_name):
            try:
                self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{self.catalog}`.`{schema}`")
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not create schema '%s': %s", schema, exc)
        if not self._schema_exists(self.schema_name):
            logger.warning(
                "Schema '%s' unavailable - falling back to '%s.default'",
                self.schema_name,
                self.catalog,
            )
            self.schema_name = "default"
        if not self._schema_exists(self.audit_schema_name):
            logger.warning(
                "Audit schema '%s' unavailable - falling back to '%s.default'",
                self.audit_schema_name,
                self.catalog,
            )
            self.audit_schema_name = "default"

    def ensure_volume(self) -> None:
        """Create the managed UC volume for checkpoints and the simulated topic."""
        try:
            self.spark.sql(
                f"CREATE VOLUME IF NOT EXISTS `{self.catalog}`.`{self.schema_name}`.`{self.volume_name}`"
            )
            self._volume_ok = True
            logger.info("Volume ready: %s", self.volume_root)
        except Exception as exc:  # noqa: BLE001
            self._volume_ok = False
            logger.warning(
                "Volume creation failed (%s). Checkpoints fall back to workspace files; "
                "the simulated streaming topic requires the volume and will not start.",
                exc,
            )

    @property
    def volume_ok(self) -> bool:
        return self._volume_ok

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema_name}/{self.volume_name}"

    def volume_path(self, *parts: str) -> str:
        return "/".join([self.volume_root, *parts])

    def topic_path(self) -> str:
        """Directory of JSONL files simulating a Kafka topic."""
        if not self._volume_ok:
            raise RuntimeError(
                "The simulated streaming topic requires the UC volume "
                f"{self.catalog}.{self.schema_name}.{self.volume_name}, which is unavailable."
            )
        return self.volume_path(self.config["streaming"]["topic_location"])

    def ensure_table(self, physical_name: str, full_name: str) -> bool:
        """Create a Delta table if absent. Returns True when created."""
        if self.spark.catalog.tableExists(full_name):
            return False
        schema = self.schema_for(physical_name)
        cols = ", ".join(
            f"`{field.name}` {_TYPE_DDL[type(field.dataType)]}" for field in schema.fields
        )
        sql = f"CREATE TABLE IF NOT EXISTS {full_name} ({cols}) USING DELTA"
        partitions = self.partition_columns.get(physical_name)
        if partitions:
            sql += f" PARTITIONED BY ({', '.join(f'`{p}`' for p in partitions)})"
        self.spark.sql(sql)
        logger.info("Created table %s", full_name)
        return True

    def ensure_all_tables(self) -> List[str]:
        """Create every reference, source, and audit table that is missing."""
        created: List[str] = []
        for key in SOURCE_SCHEMAS:
            if self.ensure_table(self.source_base(key), self.source_table(key)):
                created.append(self.source_table(key))
        for key in REF_SCHEMAS:
            if self.ensure_table(f"ref_{key}", self.ref_table(key)):
                created.append(self.ref_table(key))
        for name in AUDIT_SCHEMAS:
            if self.ensure_table(name, self.audit_table(name)):
                created.append(self.audit_table(name))
        return created

    def ensure_environment(self) -> Dict[str, Any]:
        """Create schemas, volume, and all tables. Returns a verification report."""
        self.ensure_schemas()
        self.ensure_volume()
        created = self.ensure_all_tables()
        report = {
            "catalog": self.catalog,
            "source_schema": self.schema_name,
            "audit_schema": self.audit_schema_name,
            "volume": f"{self.catalog}.{self.schema_name}.{self.volume_name}"
            if self._volume_ok
            else None,
            "volume_root": self.volume_root if self._volume_ok else None,
            "tables_created": created,
            "tables_total": len(SOURCE_SCHEMAS) + len(REF_SCHEMAS) + len(AUDIT_SCHEMAS),
        }
        return report

    # ------------------------------------------------------------- checkpoints
    def _checkpoint_file(self, name: str) -> str:
        if self._volume_ok:
            base = self.volume_path(self.checkpoint_rel)
        else:  # workspace-file fallback (config_loader defines the project root)
            # Environment-scoped (suffix from the selected storage schema):
            # dev/uat/prod runs must never share checkpoint files, or an
            # offset-based resume continues from ANOTHER environment's state.
            root = config_loader.PROJECT_ROOT / ".checkpoints"
            env = config_loader.environment_dir_name(self.schema_name)
            base = str(root / env) if env else str(root)
        return f"{base}/{name}.json"

    def save_checkpoint(self, name: str, state: Dict[str, Any]) -> None:
        """Atomically persist a generation checkpoint (JSON)."""
        path = self._checkpoint_file(name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(state, handle, indent=2, default=str)
        os.replace(tmp, path)
        logger.debug("Checkpoint saved: %s", path)

    def load_checkpoint(self, name: str) -> Dict[str, Any]:
        """Load a generation checkpoint; empty dict when absent."""
        path = self._checkpoint_file(name)
        if not os.path.exists(path):
            return {}
        try:
            with open(path, encoding="utf-8") as handle:
                return json.load(handle)
        except (json.JSONDecodeError, OSError) as exc:
            logger.warning("Checkpoint '%s' unreadable (%s); starting fresh", name, exc)
            return {}
