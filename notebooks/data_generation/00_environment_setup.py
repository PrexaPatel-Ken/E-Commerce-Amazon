# Databricks notebook source
# DBTITLE 1,00 - Environment Setup
# MAGIC %md
# MAGIC # 00 - Environment Setup
# MAGIC
# MAGIC **Purpose**: create the complete Unity Catalog storage layer for the data generation platform - source schema, audit schema, managed volume (checkpoints + simulated streaming topic), and all Delta tables - from the central `config/config.yaml`.
# MAGIC
# MAGIC **Prerequisites**: none. This is the first notebook to run.
# MAGIC
# MAGIC **Free Edition notes**: serverless compute only; Unity Catalog managed Delta tables; no DBFS mounts, no external infrastructure. If the dedicated schemas cannot be created (permissions), modules automatically fall back to `workspace.default` - the report below shows what actually happened.
# MAGIC
# MAGIC **Simulation honesty**: this project simulates Kafka/CDC/APIs with Delta + files (see documentation/architecture.md). No real brokers, databases, or web servers are used.

# COMMAND ----------

# DBTITLE 1,Load and validate central config
# Load the CENTRAL configuration - the single source of truth for every parameter.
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

CONFIG = config_loader.load_config(environment=ENVIRONMENT)  # base config + config/<env>.yaml overlay
config_validator.validate_or_raise(CONFIG)     # fail fast on any invalid value
logging_utils.setup_logging(CONFIG)

print(config_loader.display_effective_config(CONFIG))

# COMMAND ----------

# DBTITLE 1,Create schemas, volume, and tables
# Create schemas, managed volume, and every table. Idempotent: safe to re-run.
from common.storage_utils import StorageUtils

STORAGE = StorageUtils(spark, CONFIG)
ENV_REPORT = STORAGE.ensure_environment()

print("Catalog       :", ENV_REPORT["catalog"])
print("Source schema :", f"{ENV_REPORT['catalog']}.{ENV_REPORT['source_schema']}")
print("Audit schema  :", f"{ENV_REPORT['catalog']}.{ENV_REPORT['audit_schema']}")
print("Volume        :", ENV_REPORT["volume"] or "UNAVAILABLE - workspace-file fallback active")
print("Tables created this run :", len(ENV_REPORT["tables_created"]))
print("Tables managed in total :", ENV_REPORT["tables_total"], "(15 source + 3 reference + 5 audit)")
for name in ENV_REPORT["tables_created"]:
    print("   + created:", name)

# COMMAND ----------

# DBTITLE 1,Verify tables in Unity Catalog
# Independent verification: list what Unity Catalog actually contains.
src = spark.sql(f"SHOW TABLES IN {ENV_REPORT['catalog']}.{ENV_REPORT['source_schema']}").toPandas()
aud = spark.sql(f"SHOW TABLES IN {ENV_REPORT['catalog']}.{ENV_REPORT['audit_schema']}").toPandas()

expected_source = 18  # 15 source_* tables + 3 clean ref_* tables
expected_audit = 5
print(f"Tables in source schema: {len(src)} (expected {expected_source})")
print(f"Tables in audit schema : {len(aud)} (expected {expected_audit})")
assert len(src) >= expected_source, "Missing tables in source schema!"
assert len(aud) >= expected_audit, "Missing tables in audit schema!"
display(src.sort_values("tableName"))
display(aud.sort_values("tableName"))

# COMMAND ----------

# DBTITLE 1,Verify volume paths
# Confirm the simulated streaming topic + checkpoint paths are usable.
import os

if STORAGE.volume_ok:
    topic = STORAGE.topic_path()
    os.makedirs(topic, exist_ok=True)
    print("Simulated Kafka topic dir (JSONL files):", topic)
    print("Checkpoint base path:", STORAGE.volume_path(CONFIG["storage"]["checkpoint_base_path"]))
    os.makedirs(STORAGE.volume_path(CONFIG["storage"]["checkpoint_base_path"]), exist_ok=True)
    print("Environment READY - next step: run 01_master_data_generation.")
else:
    print("WARNING: UC volume unavailable - batch checkpoints fall back to workspace files;")
    print("the simulated streaming topic will not be able to start. See troubleshooting.md.")

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * Effective configuration summary (profile, volumes, storage targets, discrepancy rates).
# MAGIC * 18 tables in `workspace.ecommerce_source` (15 `source_*` + 3 `ref_*`) and 5 tables in `workspace.ecommerce_audit`.
# MAGIC * A managed volume `workspace.ecommerce_source.ecommerce_gen_files` with `checkpoints/` and `raw_topic/` directories.
# MAGIC
# MAGIC **Next**: `01_master_data_generation` (master data + 12-month historical transactional seed).

# COMMAND ----------


