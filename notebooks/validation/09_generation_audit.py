# Databricks notebook source
# DBTITLE 1,09 - Generation Audit Rollup
# MAGIC %md
# MAGIC # 09 - Generation Audit Rollup
# MAGIC
# MAGIC **Purpose**: single-pane audit rollup over every generation run - the latest terminal audit row per dataset and source type (requested vs generated vs ingested vs discrepancies), status/type coverage, the pipeline checkpoint tables (CDC, streaming, per-page API extractions), and the **honest trail**: every non-terminal and FAILED audit row is displayed, not hidden, including smoketest artifacts and orphan RUNNING markers from interrupted runs.
# MAGIC
# MAGIC **Prerequisites**: at least one of notebooks 00/01/04-08 executed (this rollup reflects whatever has run; missing runs simply show fewer rows). Read-only: nothing is written.

# COMMAND ----------

# DBTITLE 1,Latest audit row per dataset
# Setup + latest terminal audit row per dataset and source type.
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

from common import config_loader, logging_utils
from common.storage_utils import StorageUtils

# Environment selection: interactive widget (default dev); job runs pass the
# same widget name as a task parameter to select the environment.
dbutils.widgets.dropdown("environment", "dev", ["dev", "uat", "prod"], "Environment")
ENVIRONMENT = dbutils.widgets.get("environment")

CONFIG = config_loader.load_config(environment=ENVIRONMENT)
logging_utils.setup_logging(CONFIG)
STORAGE = StorageUtils(spark, CONFIG)
AUDIT = STORAGE.audit_table

# Terminal row per (dataset_name, source_type). RUNNING start-markers lose the
# tiebreak so the terminal twin (COMPLETED/FAILED/SKIPPED) is picked; orphan
# RUNNING rows from interrupted runs are handled in the honest-trail cell below.
latest = spark.sql(f"""
    WITH ranked AS (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY dataset_name, source_type
                   ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END,
                            generation_start_timestamp DESC
               ) AS rn
        FROM {AUDIT('data_generation_audit')}
    )
    SELECT dataset_name, source_type, generation_status,
           requested_record_count, generated_record_count, ingested_record_count,
           discrepancy_record_count, generation_start_timestamp, generation_end_timestamp,
           error_message
    FROM ranked
    WHERE rn = 1
    ORDER BY source_type, dataset_name
""")
display(latest)

_totals = latest.agg(
    {"requested_record_count": "sum", "generated_record_count": "sum", "ingested_record_count": "sum"}
).first()
print(
    f"Totals across {latest.count()} dataset/source-type runs: "
    f"requested={_totals['sum(requested_record_count)']:,} "
    f"generated={_totals['sum(generated_record_count)']:,} "
    f"ingested={_totals['sum(ingested_record_count)']:,}"
)

# COMMAND ----------

# DBTITLE 1,Coverage and honest trail
# Coverage by status/type + HONEST TRAIL: orphan RUNNING markers and FAILED runs.
display(spark.sql(f"""
    SELECT source_type, generation_status, COUNT(*) AS audit_rows, COUNT(DISTINCT dataset_name) AS datasets
    FROM {AUDIT('data_generation_audit')}
    GROUP BY source_type, generation_status
    ORDER BY source_type, generation_status
"""))

print(
    "Every successful run leaves a RUNNING start-marker PLUS its terminal twin - that is the"
    "\nnormal two-row audit pattern. What follows are the honest-trail exceptions: datasets"
    "\nwhere RUNNING markers have NO matching terminal row (interrupted runs), and every FAILED run."
)
display(spark.sql(f"""
    WITH per_dataset AS (
        SELECT dataset_name, source_type,
               SUM(CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END) AS start_markers,
               SUM(CASE WHEN generation_status <> 'RUNNING' THEN 1 ELSE 0 END) AS terminal_rows
        FROM {AUDIT('data_generation_audit')}
        GROUP BY dataset_name, source_type
    )
    SELECT dataset_name, source_type, start_markers, terminal_rows
    FROM per_dataset
    WHERE start_markers > terminal_rows
    ORDER BY dataset_name, source_type
"""))
display(spark.sql(f"""
    SELECT dataset_name, source_type, generation_start_timestamp, error_message
    FROM {AUDIT('data_generation_audit')}
    WHERE generation_status = 'FAILED'
    ORDER BY generation_start_timestamp
"""))
print(
    "Interpretation: customers_smoketest artifacts (early development runs) and products_api"
    "\norphan RUNNING markers (interrupted API extraction attempts during notebook 07"
    "\ndevelopment) are kept deliberately - they document what actually happened."
)

# COMMAND ----------

# DBTITLE 1,CDC, streaming, and API checkpoints
# Pipeline checkpoint tables: CDC, streaming, and per-page API extraction audit.
print("CDC generation checkpoint (shipment_cdc_events - per batch + COMPLETED marker):")
display(spark.sql(f"""
    SELECT batch_sequence, events_in_batch, cumulative_events, generation_status, updated_at
    FROM {AUDIT('cdc_generation_checkpoint')}
    ORDER BY batch_sequence, generation_status
"""))

_streaming_rows = spark.table(AUDIT("streaming_generation_checkpoint"))
print(
    f"streaming_generation_checkpoint rows: {_streaming_rows.count():,} "
    "(empty until notebook 02 - the continuous stream - has been run)"
)
if _streaming_rows.count() > 0:
    display(spark.sql(f"""
        SELECT batch_sequence, events_in_batch, cumulative_events, generation_status, updated_at
        FROM {AUDIT('streaming_generation_checkpoint')}
        ORDER BY updated_at DESC LIMIT 10
    """))

print("API extraction audit (per-page calls by api and status):")
display(spark.sql(f"""
    SELECT api_name, status, COUNT(*) AS api_pages, SUM(records_extracted) AS records_pulled,
           MAX(extraction_timestamp) AS last_pull
    FROM {AUDIT('api_extraction_audit')}
    GROUP BY api_name, status
    ORDER BY api_name, status
"""))

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * One terminal audit row per dataset/source-type (17 production runs: 3 master_data, 3 historical_seed, 2 CDC, 2 api_generation + 2 api, 4 batch_file, plus smoketest artifacts), each with requested = generated = ingested and the dataset's discrepancy count; totals sum to the medium-volume target.
# MAGIC * Honest trail: `customers_smoketest` shows FAILED and SKIPPED artifacts from early development; `products_api`/`customers_api` show orphan RUNNING markers from interrupted notebook-07 attempts - kept deliberately, never hidden.
# MAGIC * CDC checkpoint: 3 RUNNING batch rows (52,035 + 52,024 + 26,007 = 130,066 cumulative) plus a COMPLETED marker. Streaming checkpoint: empty until `02` runs. API audit: products 11 SUCCESS pages / 5,200 records, customers 52 SUCCESS pages / 26,000 records.
# MAGIC
# MAGIC **Next**: `10_discrepancy_summary` breaks down every logged discrepancy by dataset and type.

# COMMAND ----------


