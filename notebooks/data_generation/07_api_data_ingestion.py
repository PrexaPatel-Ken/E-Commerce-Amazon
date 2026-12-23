# Databricks notebook source
# DBTITLE 1,07 - API Ingestion
# MAGIC %md
# MAGIC # 07 - API Ingestion (extract → persist, with per-page audit)
# MAGIC
# MAGIC **Purpose**: ingest the mock API datasets through the full production-style path — paginate the endpoints with the retrying extractor (`api/api_extractor.py`, page size and retry policy from config), stamp every record with the batch `extraction_timestamp`, append to `source_products_api` / `source_customers_api` with ingestion metadata, and write one `api_extraction_audit` row per extracted page. Then demonstrate **incremental extraction**: simulate the external systems having updated records after the full pull, and re-extract only what changed (`updated_since`).
# MAGIC
# MAGIC **Prerequisites**: `06_api_generation` (backing stores in the volume).
# MAGIC
# MAGIC **Resumable**: full pulls are checkpointed per table; re-running skips completed pulls. Append-only ingestion means updated records land as new versions (no merge/upsert — source layer only).
# MAGIC
# MAGIC **Simulation honesty**: no HTTP; the mock server is in-process. Production differences: real auth, rate limits, network failures (the retry path mirrors what a production client does).

# COMMAND ----------

# DBTITLE 1,Setup and load mock servers
# Setup: config + load the mock API servers from the volume backing stores.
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

# Edit-then-run safety: if this REPL cached an older copy of an api module,
# reload it so the notebook always exercises the current source files.
import importlib
for _mod in ("api.api_pagination", "api.mock_api_server", "api.api_extractor"):
    if _mod in sys.modules:
        importlib.reload(sys.modules[_mod])

from common import config_loader, config_validator, logging_utils
from common.audit_logger import AuditLogger, utcnow
from common.storage_utils import StorageUtils
from api.api_extractor import ApiExtractor
from api.mock_api_server import MockApiServer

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
EXTRACTOR = ApiExtractor(CONFIG)

PRODUCT_SERVER = MockApiServer.from_file("products", STORAGE.volume_path("api_mock", "products.jsonl"), CONFIG)
CUSTOMER_SERVER = MockApiServer.from_file("customers", STORAGE.volume_path("api_mock", "customers.jsonl"), CONFIG)
print(f"products API: {len(PRODUCT_SERVER.records):,} records | customers API: {len(CUSTOMER_SERVER.records):,} records")
print(f"extractor: page_size={EXTRACTOR.page_size}, retries={EXTRACTOR.retry_count}, incremental_enabled={EXTRACTOR.incremental}")

# COMMAND ----------

# DBTITLE 1,Full extraction and persistence
# Full extraction of both endpoints -> persist with extraction timestamps +
# one api_extraction_audit row per page.
from datetime import date as date_cls, datetime as datetime_cls

from common.id_generator import event_id


def revive(record):
    """Convert ISO strings (from the JSONL backing store) back to date/datetime."""
    for field in ("created_at", "updated_at", "extraction_timestamp"):
        if isinstance(record.get(field), str):
            record[field] = datetime_cls.fromisoformat(record[field])
    if isinstance(record.get("registration_date"), str):
        record["registration_date"] = date_cls.fromisoformat(record["registration_date"])
    return record


def persist_extraction(table_key, result, extraction_id):
    """Append extracted records to the source table + per-page audit rows."""
    table = STORAGE.source_table(table_key)
    schema = STORAGE.schema_for(STORAGE.source_base(table_key))
    ingested_at = utcnow()
    rows = []
    for record in result["records"]:
        row = revive(dict(record))
        row["ingestion_timestamp"] = ingested_at
        row["processing_timestamp"] = ingested_at
        row["generation_batch_id"] = extraction_id
        rows.append(row)
    if rows:
        spark.createDataFrame(rows, schema=schema).write.mode("append").saveAsTable(table)
    audit_schema = STORAGE.schema_for("api_extraction_audit")
    page_rows = [
        {
            "extraction_id": extraction_id,
            "api_name": result["endpoint"],
            "page_number": int(page["page"]),
            "records_extracted": int(page["records"]),
            "updated_since": str(result["updated_since"]) if result["updated_since"] else None,
            "extraction_timestamp": result["extraction_timestamp"],
            "status": "SUCCESS",
            "error_message": None,
        }
        for page in result["pages"]
    ]
    if page_rows:
        spark.createDataFrame(page_rows, schema=audit_schema).write.mode("append").saveAsTable(
            STORAGE.audit_table("api_extraction_audit")
        )
    return len(rows)


FULL_PULLS = {}
for dataset, table_key, server, total in [
    ("products_api", "products_api", PRODUCT_SERVER, VOLUMES["products_api"]),
    ("customers_api", "customers_api", CUSTOMER_SERVER, VOLUMES["customers_api"]),
]:
    ckpt = STORAGE.load_checkpoint(f"api_{table_key}")
    if ckpt.get("completed"):
        print(f"{dataset}: full pull already complete ({ckpt.get('records')} records); skipping")
        continue
    start_ts = utcnow()
    batch_id = AUDIT.start_generation(dataset, "api", total)
    extraction_id = f"apiext-{event_id()[:12]}"
    result = EXTRACTOR.extract(server)
    ingested = persist_extraction(table_key, result, extraction_id)
    AUDIT.complete_generation(
        batch_id, dataset, "api", total, len(result["records"]), ingested, 0, start_ts
    )
    STORAGE.save_checkpoint(f"api_{table_key}", {"completed": True, "records": ingested, "extraction_id": extraction_id})
    FULL_PULLS[dataset] = result["extraction_timestamp"]
    print(f"{dataset}: {len(result['records']):,} records extracted via {result['api_calls_made']} API calls (extraction_id={extraction_id})")

# COMMAND ----------

# DBTITLE 1,Incremental extraction demo
# Incremental extraction demo: simulate the external systems having updated
# some records AFTER the full pull, then re-extract only what changed.
INCREMENTAL_SUMMARIES = []
for dataset, table_key, server, every_n in [
    ("products_api", "products_api", PRODUCT_SERVER, 25),
    ("customers_api", "customers_api", CUSTOMER_SERVER, 25),
]:
    if dataset not in FULL_PULLS:
        # Resume case: the full pull was skipped because its checkpoint says
        # complete, so there is no extraction baseline (updated_since) to
        # run the incremental demo from. Skip safely instead of KeyError.
        print(f"{dataset}: full pull already complete; no incremental baseline, skipping incremental demo")
        continue
    bumped = 0
    now_str = str(utcnow())  # same str(datetime) format as the backing store
    for index, record in enumerate(server.records):
        if index % every_n == 0:  # external update: bump updated_at (+price for products)
            record["updated_at"] = now_str
            if isinstance(record.get("price"), (int, float)):
                record["price"] = round(record["price"] * 1.05, 2)
            bumped += 1
    extraction_id = f"apiext-{event_id()[:12]}"
    result = EXTRACTOR.extract(server, updated_since=str(FULL_PULLS[dataset]))
    ingested = persist_extraction(table_key, result, extraction_id)
    summary = {
        "dataset": dataset,
        "external_updates_simulated": bumped,
        "records_extracted_incrementally": len(result["records"]),
        "records_ingested": ingested,
        "api_calls": result["api_calls_made"],
    }
    INCREMENTAL_SUMMARIES.append(summary)
    print(summary)

# COMMAND ----------

# DBTITLE 1,Verify API tables and audit
# Verification: actual table state, versions per id, and the extraction audit trail.
for table_key, id_column in [("products_api", "product_id"), ("customers_api", "customer_id")]:
    frame = spark.table(STORAGE.source_table(table_key))
    print(f"source_{table_key}: rows={frame.count():,} | distinct {id_column}={frame.select(id_column).distinct().count():,}")

spark.sql(f"""
    SELECT api_name, status, COUNT(*) AS audit_pages, SUM(records_extracted) AS records_pulled
    FROM {STORAGE.audit_table('api_extraction_audit')}
    GROUP BY api_name, status
""").show(truncate=False)

print("\nLatest API-table versions (append-only ingestion -> multiple versions per updated id):")
spark.sql(f"""
    SELECT product_id, COUNT(*) AS versions, MAX(extraction_timestamp) AS last_seen
    FROM {STORAGE.source_table('products_api')}
    GROUP BY product_id ORDER BY versions DESC, product_id LIMIT 5
""").show(truncate=False)

spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count
    FROM (
        SELECT *, ROW_NUMBER() OVER (
            PARTITION BY dataset_name
            ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END,
                     generation_start_timestamp DESC
        ) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
        WHERE dataset_name IN ('products_api', 'customers_api') AND source_type = 'api'
    ) WHERE rn = 1
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * Full pulls: `source_products_api` 5,000 rows via 10 API calls (page size 500), `source_customers_api` 25,000 rows via 50 API calls; every record stamped with the batch `extraction_timestamp`; one `api_extraction_audit` row per page.
# MAGIC * Incremental demo: ~200 product / ~1,000 customer updates simulated → the incremental pull extracts only those records (new versions appended — no merge, by design).
# MAGIC * Rows > distinct ids in the API tables — expected for append-only API ingestion of updated records.
# MAGIC
# MAGIC **Next**: `08_batch_data_generation` (vendor catalog, inventory, offers, coupons).

# COMMAND ----------


