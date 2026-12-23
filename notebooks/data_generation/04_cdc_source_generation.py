# Databricks notebook source
# DBTITLE 1,04 - CDC Source Generation
# MAGIC %md
# MAGIC # 04 - CDC Source Generation (source_shipments)
# MAGIC
# MAGIC **Purpose**: generate the shipment source table (250,000 rows at Medium profile) that serves as the CDC base table. Shipment records reference real orders and customers, carry tracking ids, lifecycle statuses, delivery dates, and configured discrepancies (null tracking ids, invalid order references, status typos, delivery-before-creation dates, updated_at < created_at conflicts).
# MAGIC
# MAGIC **Prerequisites**: run `00_environment_setup` and `01_master_data_generation` first (orders + customers pools come from those tables).
# MAGIC
# MAGIC **Resumable**: checkpoints progress; re-running resumes/skips without duplicates.
# MAGIC
# MAGIC **Simulation honesty**: this is a plain Delta table simulating an OLTP shipments table — NOT a CDC feed. The CDC stream is simulated in notebook `05_cdc_event_generation`. No Silver MERGE is performed anywhere in this project (source layer only).

# COMMAND ----------

# DBTITLE 1,Setup config, engine, and FK pools
# Setup: central config + storage + the generic generation engine.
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
from common.audit_logger import AuditLogger
from common.data_generator_utils import DatasetGenerator, load_id_pool
from common.id_generator import order_id as fmt_order_id
from common.storage_utils import StorageUtils
from cdc.shipment_source_generator import build_shipment_rows

# Environment selection: interactive widget (default dev); job runs pass the
# same widget name as a task parameter to select the environment.
dbutils.widgets.dropdown("environment", "dev", ["dev", "uat", "prod"], "Environment")
ENVIRONMENT = dbutils.widgets.get("environment")

CONFIG = config_loader.load_config(environment=ENVIRONMENT)
config_validator.validate_or_raise(CONFIG)
logging_utils.setup_logging(CONFIG)
VOLUMES = config_loader.get_effective_volumes(CONFIG)

STORAGE = StorageUtils(spark, CONFIG)
AUDIT = AuditLogger(spark, STORAGE)
GENERATOR = DatasetGenerator(spark, CONFIG, STORAGE, AUDIT)

CUSTOMER_IDS = load_id_pool(spark, STORAGE.ref_table("customers"), "customer_id")
ORDER_IDS = [fmt_order_id(i) for i in range(VOLUMES["orders"])]
POOLS = {"customers": CUSTOMER_IDS, "orders": ORDER_IDS}
print(f"Pools: customers={len(CUSTOMER_IDS):,} orders={len(ORDER_IDS):,} | shipments target={VOLUMES['shipments']:,}")

# COMMAND ----------

# DBTITLE 1,Generate source_shipments
# Generate source_shipments (dirty source table; duplicate rows injected at ~2%).
SHIPMENT_SUMMARY = GENERATOR.generate(
    dataset_name="source_shipments",
    table_kind="source",
    table_key="shipments",
    total=VOLUMES["shipments"],
    row_builder=build_shipment_rows,
    source_type="cdc_source",
    dirty=True,
    seed_key="shipments",
    checkpoint_key="source_shipments",
    pools=POOLS,
)
print(SHIPMENT_SUMMARY)

# COMMAND ----------

# DBTITLE 1,Verify shipments table and audit
# Verification: actual table state + latest audit row.
shipments_table = STORAGE.source_table("shipments")
rows = spark.table(shipments_table).count()
distinct_ids = spark.table(shipments_table).select("shipment_id").distinct().count()
null_tracking = spark.table(shipments_table).filter("tracking_id IS NULL").count()
print(f"source_shipments: rows={rows:,} | distinct shipment_ids={distinct_ids:,} | null tracking={null_tracking:,}")

spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count,
           discrepancy_record_count, error_message
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY dataset_name ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END, generation_start_timestamp DESC) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
        WHERE dataset_name = 'source_shipments'
    ) WHERE rn = 1
""").show(truncate=False)

spark.table(shipments_table).groupBy("shipment_status").count().orderBy("count", ascending=False).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * `source_shipments`: 250,000 requested rows → ~255,000 written (includes ~2% injected duplicates), 250,000 distinct shipment_ids, plus configured null/FK/format/business-value discrepancies logged to `generation_discrepancy_log`.
# MAGIC * One COMPLETED audit row (RUNNING + terminal) for dataset `source_shipments`.
# MAGIC
# MAGIC **Next**: `05_cdc_event_generation` (the CDC change-event stream over these shipments).

# COMMAND ----------


