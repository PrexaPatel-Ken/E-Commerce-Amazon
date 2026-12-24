# Databricks notebook source
# DBTITLE 1,08 - Batch Data Generation
# MAGIC %md
# MAGIC # 08 - Batch Data Generation (vendor catalog, inventory, offers, coupons)
# MAGIC
# MAGIC **Purpose**: generate the four batch-file source datasets - `source_vendor_catalog` (50,000 vendor-product listings at Medium profile), `source_inventory` (50,000 stock records), `source_vendor_offers` (10,000 discount windows), `source_coupons` (5,000 marketing coupons). Vendor-product rows draw valid foreign keys from the reference tables (`ref_vendors`, `ref_products`) so clean rows join back to master data; catalog listings carry vendor-specific price markups over the reference price.
# MAGIC
# MAGIC **Prerequisites**: run `00_environment_setup` and `01_master_data_generation` first (vendor + product pools come from the reference tables).
# MAGIC
# MAGIC **Resumable**: every dataset checkpoints progress; re-running resumes/skips without duplicates. Failures are isolated - one broken feed logs a FAILED audit row and does not stop the rest.
# MAGIC
# MAGIC **Simulation honesty**: each dataset simulates a nightly vendor batch file (SFTP drop / ERP extract) loaded into a Delta source table. No real file transfer occurs; the engine writes straight to the source tables. No Silver MERGE is performed anywhere (source layer only, by design).

# COMMAND ----------

# DBTITLE 1,Setup config, engine, and FK pools
# Setup: central config + storage + engine + vendor/product FK pools.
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

# Edit-then-run safety: reload modules if this REPL cached older copies.
import importlib
for _mod in ("batch.vendor_generator", "batch.catalog_generator", "batch.inventory_generator",
             "batch.offers_generator", "batch.coupons_generator", "batch.batch_ingestion"):
    if _mod in sys.modules:
        importlib.reload(sys.modules[_mod])

from common import config_loader, config_validator, logging_utils
from common.audit_logger import AuditLogger
from common.data_generator_utils import DatasetGenerator
from common.storage_utils import StorageUtils
from batch.batch_ingestion import run_batch_generation
from batch.vendor_generator import load_batch_pools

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

POOLS = load_batch_pools(spark, STORAGE)
BATCH_TARGETS = {k: VOLUMES[k] for k in ("vendor_catalog", "inventory", "vendor_offers", "coupons")}
print(f"Pools: vendors={len(POOLS['vendors']):,} products={len(POOLS['product_ids']):,}")
print(f"Targets: {BATCH_TARGETS}")

# COMMAND ----------

# DBTITLE 1,Generate batch datasets
# Generate all four batch datasets through the orchestrator (isolated failures).
BATCH_SUMMARIES = run_batch_generation(GENERATOR, VOLUMES, POOLS)

for summary in BATCH_SUMMARIES:
    print(summary)

failed = [s for s in BATCH_SUMMARIES if s.get("status") == "FAILED"]
assert not failed, f"Batch datasets failed: {[f['dataset'] for f in failed]}"
print(f"\nAll {len(BATCH_SUMMARIES)} batch datasets completed.")

# COMMAND ----------

# DBTITLE 1,Verify batch tables and audit
# Verification: actual table state, status distributions, latest audit rows.
for table_key, id_column in [
    ("vendor_catalog", "catalog_id"),
    ("inventory", "inventory_id"),
    ("vendor_offers", "offer_id"),
    ("coupons", "coupon_id"),
]:
    frame = spark.table(STORAGE.source_table(table_key))
    print(f"source_{table_key}: rows={frame.count():,} | distinct {id_column}={frame.select(id_column).distinct().count():,}")

spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count,
           discrepancy_record_count, error_message
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY dataset_name
            ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END,
                     generation_start_timestamp DESC
        ) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
        WHERE dataset_name IN ('source_vendor_catalog', 'source_inventory', 'source_vendor_offers', 'source_coupons')
    ) WHERE rn = 1
""").show(truncate=False)

spark.sql(f"""
    SELECT source_dataset, discrepancy_type, COUNT(*) AS logged
    FROM {STORAGE.audit_table('generation_discrepancy_log')}
    WHERE source_dataset IN ('vendor_catalog', 'inventory', 'vendor_offers', 'coupons')
    GROUP BY source_dataset, discrepancy_type
    ORDER BY source_dataset, logged DESC
""").show(50, truncate=False)

spark.table(STORAGE.source_table("vendor_offers")).groupBy("offer_status").count().orderBy("count", ascending=False).show(truncate=False)
spark.table(STORAGE.source_table("coupons")).groupBy("coupon_status").count().orderBy("count", ascending=False).show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * `source_vendor_catalog`: 50,000 requested rows -> ~51,000 written (includes ~2% injected duplicates); `source_inventory`: 50,000 -> ~51,000; `source_vendor_offers`: 10,000 -> ~10,200; `source_coupons`: 5,000 -> ~5,100. Each carries configured null/FK/format/business-value discrepancies logged to `generation_discrepancy_log`.
# MAGIC * One COMPLETED audit row per dataset (source_type `batch_file`); a FAILED row with its error message would isolate a broken feed without stopping the rest.
# MAGIC * Offer/coupon status mixes follow their configured weights; distinct ids equal the requested volumes.
# MAGIC
# MAGIC **Next**: `02_kafka_streaming_generation` (continuous streaming; build only) or `09_generation_audit` (audit rollup).

# COMMAND ----------


