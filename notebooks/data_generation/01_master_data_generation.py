# Databricks notebook source
# DBTITLE 1,01 - Master Data + Historical Seed
# MAGIC %md
# MAGIC # 01 - Master Data Generation + 12-Month Historical Transactional Seed
# MAGIC
# MAGIC **Purpose**: generate clean reference + dirty source variants of the master datasets (customers 25K, products 5K, vendors 1K at the Medium profile), then seed a full 12-month historical backlog of transactional events **into the streaming event tables** (order items 500K rows / 250K distinct orders, transactions 250K, wishlist events 250K). The continuous streaming notebook (02) later appends live events to these SAME tables.
# MAGIC
# MAGIC **Prerequisites**: run `00_environment_setup` first (schemas, volume, tables exist).
# MAGIC
# MAGIC **Resumable**: every dataset checkpoints its progress; re-running this notebook resumes/skips completed datasets without duplicating rows (set `enable_resume_generation: false` to regenerate from scratch - and truncate the tables first).
# MAGIC
# MAGIC **Simulation honesty**: master data simulates OLTP master tables; the historical seed simulates an event backlog that would have accumulated in the (simulated) event bus over 12 months. Real systems would replay these from Kafka retention or snapshots.

# COMMAND ----------

# DBTITLE 1,Load config and effective volumes
# Load the central configuration (single source of truth).
import sys

# Locate the project root WITHOUT hardcoded paths: walk up from this
# notebook's directory (the default CWD on Databricks Runtime 14+) until the
# folder containing common/ is found. Works identically in the Git folder
# and in any workspace copy of the project.
from pathlib import Path


def _find_project_root():
    here = Path.cwd()
    for candidate in (here, *here.parents):
        if (candidate / "common" / "config_loader.py").exists():
            return str(candidate)
    raise FileNotFoundError(
        f"Project root (folder containing common/) not found above {here}"
    )


PROJECT_ROOT = _find_project_root()
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from common import config_loader, config_validator, logging_utils

# Environment selection: interactive widget (default dev); job runs pass the
# same widget name as a task parameter to select the environment.
dbutils.widgets.dropdown("environment", "dev", ["dev", "uat", "prod"], "Environment")
ENVIRONMENT = dbutils.widgets.get("environment")

CONFIG = config_loader.load_config(environment=ENVIRONMENT)
config_validator.validate_or_raise(CONFIG)
logging_utils.setup_logging(CONFIG)
VOLUMES = config_loader.get_effective_volumes(CONFIG)

print(f"Profile '{CONFIG['execution_profiles']['selected_profile']}' -> "
      f"customers={VOLUMES['customers']:,} products={VOLUMES['products']:,} vendors={VOLUMES['vendors']:,}")
print(f"Historical seed: order_items={VOLUMES['order_items']:,} rows "
      f"(orders={VOLUMES['orders']:,} distinct), transactions={VOLUMES['transactions']:,}, "
      f"wishlist={VOLUMES['wishlist_events']:,}")

# COMMAND ----------

# DBTITLE 1,Generate master data (ref + source)
# Generate master data: CLEAN reference + DIRTY source variants share the same
# base rows (same seed key), so ref and source ids align for FK validation.
from common.audit_logger import AuditLogger
from common.data_generator_utils import (
    DatasetGenerator,
    build_customer_rows,
    build_product_rows,
)
from common.storage_utils import StorageUtils
from batch.vendor_generator import build_vendor_rows

STORAGE = StorageUtils(spark, CONFIG)
AUDIT = AuditLogger(spark, STORAGE)
GENERATOR = DatasetGenerator(spark, CONFIG, STORAGE, AUDIT)

MASTER_SUMMARIES = []
for kind, table_key, total, builder in [
    ("ref", "customers", VOLUMES["customers"], build_customer_rows),
    ("source", "customers", VOLUMES["customers"], build_customer_rows),
    ("ref", "products", VOLUMES["products"], build_product_rows),
    ("source", "products", VOLUMES["products"], build_product_rows),
    ("ref", "vendors", VOLUMES["vendors"], build_vendor_rows),
    ("source", "vendors", VOLUMES["vendors"], build_vendor_rows),
]:
    summary = GENERATOR.generate(
        dataset_name=(f"ref_{table_key}" if kind == "ref" else f"source_{table_key}"),
        table_kind=kind,
        table_key=table_key,
        total=total,
        row_builder=builder,
        source_type="master_data",
        dirty=(kind == "source"),
        seed_key=table_key,               # same rng stream -> aligned base rows
        checkpoint_key=f"{kind}_{table_key}",
    )
    MASTER_SUMMARIES.append(summary)
    print(summary)

import pandas as pd
pd.DataFrame(MASTER_SUMMARIES)

# COMMAND ----------

# DBTITLE 1,Seed historical transactional events
# Seed 12 months of historical transactional events INTO the streaming event
# tables. source_orders_events is item-grain: order_id repeats across
# ~items/order rows; orders volume = DISTINCT order_ids in the table.
from common.data_generator_utils import load_id_pool
from common.id_generator import order_id as fmt_order_id
from kafka_streaming import streaming_event_generator as seg

CUSTOMER_IDS = load_id_pool(spark, STORAGE.ref_table("customers"), "customer_id")
PRODUCT_IDS = load_id_pool(spark, STORAGE.ref_table("products"), "product_id")
ORDER_IDS = [fmt_order_id(i) for i in range(VOLUMES["orders"])]

POOLS = {
    "customers": CUSTOMER_IDS,
    "products": PRODUCT_IDS,
    "orders": ORDER_IDS,
    "orders_total": VOLUMES["orders"],
    "order_items_total": VOLUMES["order_items"],
}
print(f"FK pools loaded: customers={len(CUSTOMER_IDS):,}, products={len(PRODUCT_IDS):,}, orders={len(ORDER_IDS):,}")

SEED_SUMMARIES = []
for dataset_name, table_key, total, builder in [
    ("orders_events_seed", "orders_events", VOLUMES["order_items"], seg.build_order_event_rows),
    ("transactions_events_seed", "transactions_events", VOLUMES["transactions"], seg.build_transaction_event_rows),
    ("wishlist_events_seed", "wishlist_events", VOLUMES["wishlist_events"], seg.build_wishlist_event_rows),
]:
    summary = GENERATOR.generate(
        dataset_name=dataset_name,
        table_kind="source",
        table_key=table_key,
        total=total,
        row_builder=builder,
        source_type="historical_seed",
        dirty=True,
        seed_key=table_key,
        checkpoint_key=dataset_name,
        pools=POOLS,
    )
    SEED_SUMMARIES.append(summary)
    print(summary)

pd.DataFrame(SEED_SUMMARIES)

# COMMAND ----------

# DBTITLE 1,Report actual table counts and audit status
# Report ACTUAL counts from the tables (verification, not just summaries).
report_rows = []
for label, table, key in [
    ("ref_customers", STORAGE.ref_table("customers"), None),
    ("source_customers", STORAGE.source_table("customers"), "customer_id"),
    ("ref_products", STORAGE.ref_table("products"), None),
    ("source_products", STORAGE.source_table("products"), "product_id"),
    ("ref_vendors", STORAGE.ref_table("vendors"), None),
    ("source_vendors", STORAGE.source_table("vendors"), "vendor_id"),
    ("source_orders_events (item grain)", STORAGE.source_table("orders_events"), "order_id"),
    ("source_transactions_events", STORAGE.source_table("transactions_events"), "transaction_id"),
    ("source_wishlist_events", STORAGE.source_table("wishlist_events"), "wishlist_event_id"),
]:
    frame = spark.table(table)
    total = frame.count()
    distinct = frame.select(key).distinct().count() if key else total
    report_rows.append({"dataset": label, "rows": total, "distinct_keys": distinct})

COUNTS = pd.DataFrame(report_rows)
display(COUNTS)

orders_in_events = spark.sql(
    f"SELECT COUNT(DISTINCT order_id) AS distinct_orders FROM {STORAGE.source_table('orders_events')}"
).collect()[0]["distinct_orders"]
print(f"Distinct orders seeded in source_orders_events: {orders_in_events:,} (target {VOLUMES['orders']:,})")

print("\nLatest audit status per dataset:")
spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count,
           discrepancy_record_count, error_message
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY dataset_name ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END, generation_start_timestamp DESC) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
    ) WHERE rn = 1 ORDER BY dataset_name
""").show(50, truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * 6 master datasets: `ref_customers` / `source_customers` (25,000), `ref_products` / `source_products` (5,000), `ref_vendors` / `source_vendors` (1,000). Source variants carry ~2% injected duplicate rows plus configured null/format/FK/business-value discrepancies.
# MAGIC * Historical seed: `source_orders_events` 500,000 item-grain rows (= 250,000 distinct orders), `source_transactions_events` 250,000, `source_wishlist_events` 250,000.
# MAGIC * Audit rows (RUNNING + terminal) for all 9 datasets in `data_generation_audit`; discrepancy rows in `generation_discrepancy_log`.
# MAGIC * Re-running resumes: completed datasets are skipped without re-writing.
# MAGIC
# MAGIC **Next**: `04_cdc_source_generation` (shipment source table), then `05_cdc_event_generation`.

# COMMAND ----------


