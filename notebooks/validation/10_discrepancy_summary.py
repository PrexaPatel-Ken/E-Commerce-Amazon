# Databricks notebook source
# DBTITLE 1,10 - Discrepancy Summary
# MAGIC %md
# MAGIC # 10 - Discrepancy Summary
# MAGIC
# MAGIC **Purpose**: roll up every logged discrepancy (`generation_discrepancy_log`) by dataset and type, with per-dataset rates against the actual generated volumes, observed overall rates vs the configured targets (null 2%, duplicates 2%, invalid FKs 1%, formats 1%, business values 1%, late arrivals 2%, conflicting updates 1%), and the severity distribution with samples - proving the injected dirty data is exactly what the log says it is.
# MAGIC
# MAGIC **Prerequisites**: notebooks 01/04-08 executed (their generation runs produced the log rows). Read-only: nothing is written.
# MAGIC
# MAGIC **Note**: `customers_smoketest` rows (early development artifacts) are excluded from rates but still counted in the severity rollup for honesty.

# COMMAND ----------

# DBTITLE 1,Per-dataset discrepancy matrix and rates
# Setup + per-dataset x per-type matrix with rates against generated volumes.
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

from pyspark.sql import Row
from pyspark.sql.functions import col, round as spark_round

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

# discrepancy-log source_dataset -> (audit dataset_name, source_type) providing the
# generated-volume basis for the rate; smoketest artifacts are excluded from rates.
BASIS_MAP = {
    "customers": ("source_customers", "master_data"),
    "products": ("source_products", "master_data"),
    "vendors": ("source_vendors", "master_data"),
    "orders_events": ("orders_events_seed", "historical_seed"),
    "transactions_events": ("transactions_events_seed", "historical_seed"),
    "wishlist_events": ("wishlist_events_seed", "historical_seed"),
    "shipments": ("source_shipments", "cdc_source"),
    "shipment_cdc_events": ("shipment_cdc_events", "cdc"),
    "products_api": ("products_api", "api_generation"),
    "customers_api": ("customers_api", "api_generation"),
    "vendor_catalog": ("source_vendor_catalog", "batch_file"),
    "inventory": ("source_inventory", "batch_file"),
    "vendor_offers": ("source_vendor_offers", "batch_file"),
    "coupons": ("source_coupons", "batch_file"),
}

_latest_counts = {
    (r["dataset_name"], r["source_type"]): r["generated_record_count"]
    for r in spark.sql(f"""
        WITH ranked AS (
            SELECT dataset_name, source_type, generated_record_count,
                   ROW_NUMBER() OVER (
                       PARTITION BY dataset_name, source_type
                       ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END,
                                generation_start_timestamp DESC
                   ) AS rn
            FROM {AUDIT('data_generation_audit')}
            WHERE generation_status = 'COMPLETED'
        )
        SELECT dataset_name, source_type, generated_record_count FROM ranked WHERE rn = 1
    """).collect()
}
basis = {ds: _latest_counts.get(pair, 0) for ds, pair in BASIS_MAP.items()}
assert all(basis.values()), f"missing audit basis for: {[ds for ds, b in basis.items() if not b]}"
print("Generated-volume basis (rows):", {k: f"{v:,}" for k, v in basis.items()})

basis_df = spark.createDataFrame([Row(source_dataset=ds, basis_generated=cnt) for ds, cnt in basis.items()])
display(
    spark.sql(f"""
        SELECT source_dataset, discrepancy_type, COUNT(*) AS logged
        FROM {AUDIT('generation_discrepancy_log')}
        GROUP BY source_dataset, discrepancy_type
    """)
    .join(basis_df, "source_dataset")
    .withColumn("rate_pct", spark_round(100 * col("logged") / col("basis_generated"), 3))
    .orderBy("source_dataset", "discrepancy_type")
)

# COMMAND ----------

# DBTITLE 1,Observed rates vs configured targets
# Observed overall rates vs configured targets.
_targets = {name: cfg["rate"] for name, cfg in CONFIG["discrepancies"].items() if cfg.get("enabled", True)}
_total_basis = sum(basis.values())
_overall = {r["discrepancy_type"]: r["logged"] for r in spark.sql(f"""
    SELECT discrepancy_type, COUNT(*) AS logged
    FROM {AUDIT('generation_discrepancy_log')}
    WHERE source_dataset IN ({', '.join(f"'{ds}'" for ds in basis)})
    GROUP BY discrepancy_type
""").collect()}

print(f"Total generated rows across rated datasets: {_total_basis:,}\n")
rows = []
for dtype, target in sorted(_targets.items()):
    logged = _overall.get(dtype, 0)
    observed = logged / _total_basis if _total_basis else 0.0
    rows.append(Row(discrepancy_type=dtype, target_pct=round(target * 100, 2),
                    observed_pct=round(observed * 100, 3), logged=logged))
rows.append(Row(discrepancy_type="(none logged)", target_pct=None, observed_pct=None,
                logged=sum(v for k, v in _overall.items() if k not in _targets)))
display(spark.createDataFrame(rows))
print(
    "Observed rates are per-record against ALL generated rows, so they land near the"
    "\nconfigured targets on average (each corruption fires independently per record;"
    "\nper-dataset rates vary with the corruption opportunities each schema exposes)."
)

# COMMAND ----------

# DBTITLE 1,Severity distribution and samples
# Severity distribution + one sample description per severity.
display(spark.sql(f"""
    SELECT severity, COUNT(*) AS logged
    FROM {AUDIT('generation_discrepancy_log')}
    GROUP BY severity
    ORDER BY severity
"""))
display(spark.sql(f"""
    SELECT source_dataset, discrepancy_type, severity, record_id,
           substring(discrepancy_description, 1, 90) AS description
    FROM {AUDIT('generation_discrepancy_log')}
    WHERE severity = 'HIGH' ORDER BY generated_timestamp LIMIT 5
"""))
display(spark.sql(f"""
    SELECT source_dataset, discrepancy_type, severity, record_id,
           substring(discrepancy_description, 1, 90) AS description
    FROM {AUDIT('generation_discrepancy_log')}
    WHERE severity IN ('MEDIUM', 'LOW') ORDER BY generated_timestamp LIMIT 5
"""))

_smoke = spark.sql(f"""
    SELECT COUNT(*) AS smoketest_rows
    FROM {AUDIT('generation_discrepancy_log')}
    WHERE source_dataset = 'customers_smoketest'
""").first()["smoketest_rows"]
print(f"Honest trail: customers_smoketest rows (development artifact, excluded from rates): {_smoke}")

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * Per-dataset matrix: all 7 discrepancy types logged for every rated dataset, with per-type rates in the low single-digit percents (e.g. orders_events at 510k rows logs ~10k late-arriving rows ~2%, ~5k invalid-FK rows ~1%). Rates are per-record so overlapping corruptions on one record are each counted.
# MAGIC * Overall observed rates land near the configured targets (null 2%, duplicates 2%, invalid FK 1%, formats 1%, business values 1%, late arrivals 2%, conflicting updates 1%) - deviations reflect which corruptions each schema actually supports (e.g. format typos exist only where enumerated values occur).
# MAGIC * Severity rollup: HIGH (invalid FKs / business values), MEDIUM (nulls, duplicates, late arrivals, conflicts), LOW (formats) with example descriptions and record ids; `customers_smoketest` development artifacts shown separately.
# MAGIC
# MAGIC **Next**: task-11 validation checks run physical row-level verification of these same injected issues.

# COMMAND ----------


