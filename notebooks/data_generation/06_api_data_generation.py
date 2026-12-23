# Databricks notebook source
# DBTITLE 1,06 - API Data Generation
# MAGIC %md
# MAGIC # 06 - API Data Generation (mock external APIs)
# MAGIC
# MAGIC **Purpose**: generate the datasets that the mock APIs serve — a product-catalog API (5,000 records) and a customer CRM API (25,000 records) at Medium profile. These are EXTERNAL SYSTEM views: they share the product/customer id spaces with the internal ref catalog (so cross-dataset relationships stay validatable) but carry their own values, recent staggered `updated_at` values (for incremental extraction), and their own discrepancies (nulls, bad formats, invalid values, invalid references).
# MAGIC
# MAGIC The records are persisted as JSONL backing stores in the UC volume; notebook `07_api_ingestion` extracts them through the paginated API path.
# MAGIC
# MAGIC **Prerequisites**: `00_environment_setup` (volume) — API ids align with `01_master_data_generation` ref tables.
# MAGIC
# MAGIC **Resumable**: checkpoints per backing store; re-running skips completed datasets.
# MAGIC
# MAGIC **Simulation honesty**: no web server, no HTTP. The "API" is an in-process mock (`api/mock_api_server.py`) reading JSONL — Databricks Free Edition has no inbound network. A production pipeline would call a real REST endpoint with auth, rate limits, and transient failures.

# COMMAND ----------

# DBTITLE 1,Generate mock API backing stores
# Generate the mock API backing datasets (the simulated external systems).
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
from common.audit_logger import AuditLogger, utcnow
from common.data_generator_utils import DiscrepancyBuffer, GenerationContext
from common.storage_utils import StorageUtils
from api.customer_api_generator import build_customer_api_records
from api.mock_api_server import MockApiServer
from api.product_api_generator import build_product_api_records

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

API_DATASETS = [
    ("products_api", "products", build_product_api_records, VOLUMES["products_api"], "products.jsonl"),
    ("customers_api", "customers", build_customer_api_records, VOLUMES["customers_api"], "customers.jsonl"),
]

SUMMARIES = []
for dataset, endpoint, builder, total, file_name in API_DATASETS:
    ckpt = STORAGE.load_checkpoint(f"mock_{dataset}")
    if ckpt.get("completed"):
        print(f"{dataset}: backing store already complete ({ckpt.get('records')} records); skipping")
        continue
    start_ts = utcnow()
    batch_id = AUDIT.start_generation(dataset, "api_generation", total)
    buffer = DiscrepancyBuffer()
    buffer.attach(spark, STORAGE)
    ctx = GenerationContext(CONFIG, dataset, 0, dirty=True)
    ctx.batch_id = batch_id
    ctx.log_buffer = buffer
    records = builder(ctx, 0, total)
    MockApiServer(endpoint, records, CONFIG).save(STORAGE.volume_path("api_mock", file_name))
    discrepancy_count = buffer.total_logged + len(buffer)
    buffer.flush()
    AUDIT.complete_generation(
        batch_id, dataset, "api_generation", total, len(records), 0,
        discrepancy_count, start_ts,
    )
    STORAGE.save_checkpoint(f"mock_{dataset}", {"completed": True, "records": len(records)})
    SUMMARIES.append({"dataset": dataset, "records": len(records), "discrepancies": discrepancy_count})
    print(SUMMARIES[-1])

# COMMAND ----------

# DBTITLE 1,Verify backing stores and audit
# Verification: reload the backing stores from the volume; confirm paging + audit.
for dataset, endpoint, builder, total, file_name in API_DATASETS:
    server = MockApiServer.from_file(endpoint, STORAGE.volume_path("api_mock", file_name), CONFIG)
    first = server.get_page(1, 5)
    print(f"{endpoint} API: {len(server.records):,} records | page 1 -> status={first['status']}, total_pages={first['total_pages']}, total_records={first['total_records']}")

spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count, discrepancy_record_count
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY dataset_name
            ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END,
                     generation_start_timestamp DESC
        ) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
        WHERE dataset_name IN ('products_api', 'customers_api')
    ) WHERE rn = 1
""").show(truncate=False)

spark.sql(f"""
    SELECT source_dataset, discrepancy_type, COUNT(*) AS logged
    FROM {STORAGE.audit_table('generation_discrepancy_log')}
    WHERE source_dataset IN ('products_api', 'customers_api')
    GROUP BY source_dataset, discrepancy_type
    ORDER BY source_dataset, logged DESC
""").show(50, truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * `products` API backing store: 5,000 records (JSONL in the volume, `api_mock/products.jsonl`); `customers` API: 25,000 records.
# MAGIC * Both datasets COMPLETED in `data_generation_audit` (source_type `api_generation`), with discrepancy counts logged per type in `generation_discrepancy_log`.
# MAGIC
# MAGIC **Next**: `07_api_ingestion` — extract through the paginated API path into `source_products_api` / `source_customers_api`.

# COMMAND ----------


