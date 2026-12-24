# Databricks notebook source
# DBTITLE 1,05 - CDC Event Generation
# MAGIC %md
# MAGIC # 05 - CDC Event Generation (simulated change data capture)
# MAGIC
# MAGIC **Purpose**: generate a CDC change-event stream over `source_shipments` (125,000 events at Medium profile): INSERT/UPDATE/DELETE operations with before/after values and monotonically increasing event sequences, plus realistic capture noise — out-of-order sequences, duplicate events, late-arriving events, and invalid shipment references — all rate-configurable and logged as discrepancies.
# MAGIC
# MAGIC **Prerequisites**: run `04_cdc_source_generation` first (CDC events reference its shipments).
# MAGIC
# MAGIC **Resumable**: dual checkpointing — the generic engine's JSON restart checkpoint plus per-batch rows in the `cdc_generation_checkpoint` audit table.
# MAGIC
# MAGIC **Scope note (by design)**: NO Silver MERGE is applied. This project generates and ingests source data only; applying the change stream into a target table is downstream Silver work (Auto CDC / MERGE INTO) that this platform deliberately leaves out.
# MAGIC
# MAGIC **Simulation honesty**: in production this stream would come from a CDC capture tool (Debezium, Oracle GoldenGate, AWS DMS) reading the OLTP database's transaction log; here it is generated directly.

# COMMAND ----------

# DBTITLE 1,Setup config, engine, and shipment pool
# Setup: central config + pools (shipment ids come from the source table).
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
from common.storage_utils import StorageUtils
from cdc.cdc_event_capture import CdcEventCapture
from cdc.shipment_change_generator import build_shipment_change_rows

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
CAPTURE = CdcEventCapture(spark, STORAGE)

SHIPMENT_IDS = load_id_pool(spark, STORAGE.source_table("shipments"), "shipment_id")
POOLS = {"shipments": SHIPMENT_IDS}
print(f"CDC pool: shipments={len(SHIPMENT_IDS):,} | cdc_events target={VOLUMES['cdc_events']:,} | weights={CONFIG['cdc']['operation_weights']}")

# COMMAND ----------

# DBTITLE 1,Generate CDC change events with per-batch checkpoints
# Generate CDC change events; every completed batch also appends a row to the
# cdc_generation_checkpoint audit table (SQL-queryable progress tracking).
CDC_CHECKPOINT_ID = "shipment_cdc_events"

def capture_cdc_batch(batch_seq: int, events_in_batch: int, cumulative_events: int):
    CAPTURE.capture(
        checkpoint_id=CDC_CHECKPOINT_ID,
        batch_sequence=batch_seq,
        events_in_batch=events_in_batch,
        cumulative_events=cumulative_events,
        status="RUNNING",
    )

CDC_SUMMARY = GENERATOR.generate(
    dataset_name="shipment_cdc_events",
    table_kind="source",
    table_key="shipment_cdc_events",
    total=VOLUMES["cdc_events"],
    row_builder=build_shipment_change_rows,
    source_type="cdc",
    dirty=True,
    seed_key="shipment_cdc_events",
    checkpoint_key="shipment_cdc_events",
    pools=POOLS,
    batch_callback=capture_cdc_batch,
)
print(CDC_SUMMARY)

# Terminal checkpoint row marks the generation complete.
CAPTURE.capture(
    checkpoint_id=CDC_CHECKPOINT_ID,
    batch_sequence=CDC_SUMMARY["generated"] // CONFIG["generation"]["generation_batch_size"],
    events_in_batch=0,
    cumulative_events=CDC_SUMMARY["generated"],
    status="COMPLETED",
)

# COMMAND ----------

# DBTITLE 1,Verify CDC stream characteristics
# Verification: measure the ACTUAL CDC stream characteristics.
from cdc.cdc_event_writer import (
    cdc_operation_report,
    duplicate_change_count,
    invalid_shipment_reference_count,
    out_of_order_sequence_count,
)

events_table = STORAGE.source_table("shipment_cdc_events")
shipments_table = STORAGE.source_table("shipments")

total_events = spark.table(events_table).count()
ops = cdc_operation_report(spark, events_table)
print(f"CDC events: total={total_events:,} (target {VOLUMES['cdc_events']:,} + injected noise)")
print(f"Operation mix: {ops} (configured weights {CONFIG['cdc']['operation_weights']})")
print(f"Out-of-order events: {out_of_order_sequence_count(spark, events_table):,}")
print(f"Duplicate change events: {duplicate_change_count(spark, events_table):,}")
print(f"Invalid shipment references: {invalid_shipment_reference_count(spark, events_table, shipments_table):,}")

print("\nCDC checkpoint history (cdc_generation_checkpoint):")
CAPTURE.history(CDC_CHECKPOINT_ID).show(50, truncate=False)

spark.sql(f"""
    SELECT dataset_name, generation_status, generated_record_count, ingested_record_count,
           discrepancy_record_count, error_message
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY dataset_name ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END, generation_start_timestamp DESC) AS rn
        FROM {STORAGE.audit_table('data_generation_audit')}
        WHERE dataset_name = 'shipment_cdc_events'
    ) WHERE rn = 1
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * `source_shipment_cdc_events`: 125,000 requested events → slightly more written (duplicate capture events injected), with operation mix ≈ I 20% / U 70% / D 10% per config.
# MAGIC * Measurable noise: out-of-order sequences, duplicate change events, late-arriving events, invalid shipment references — all visible in `generation_discrepancy_log`.
# MAGIC * Per-batch progress rows + a COMPLETED row in `cdc_generation_checkpoint`.
# MAGIC * COMPLETED audit row for dataset `shipment_cdc_events`.
# MAGIC
# MAGIC **Next**: `06_api_generation` / `07_api_ingestion` (offline mock API datasets).

# COMMAND ----------


