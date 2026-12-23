# Databricks notebook source
# DBTITLE 1,03 - Streaming Monitor (read-only)
# MAGIC %md
# MAGIC # 03 - Streaming Event Ingestion Monitor (READ-ONLY)
# MAGIC
# MAGIC **Purpose**: live, read-only observability for the continuous stream started by `02_kafka_streaming_generation` - event volumes and freshness in the four `source_*_events` tables, streaming checkpoint progress, live discrepancy flow, and simulated-topic backlog. This notebook never starts, stops, or writes anything: it only SELECTs, so it is safe to run at any time, including while `02` is streaming.
# MAGIC
# MAGIC **Prerequisites**: `02` currently running (or previously run). Re-run the monitor cell to refresh the picture while the stream is live.

# COMMAND ----------

# DBTITLE 1,Read-only stream monitor
# READ-ONLY monitor: table growth, freshness, checkpoint progress, topic backlog.
import os
import sys

PROJECT_ROOT = "/Workspace/Users/prexa.patel@kenexai.com/ecommerce_data_generation"
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from common import config_loader, logging_utils
from common.audit_logger import utcnow
from common.storage_utils import StorageUtils

CONFIG = config_loader.load_config()
logging_utils.setup_logging(CONFIG)
STORAGE = StorageUtils(spark, CONFIG)
STORAGE.ensure_volume()  # only confirms/creates the volume; no data writes
NOW = utcnow()
print(f"Monitored at: {NOW}\n")

# 1) Event tables: totals, streaming share, and freshness of live ingestion
for table_key in ("orders_events", "transactions_events", "wishlist_events", "shipments_events"):
    row = spark.sql(f"""
        SELECT COUNT(*) AS total_rows,
               SUM(CASE WHEN generation_batch_id LIKE 'streaming%' THEN 1 ELSE 0 END) AS streaming_rows,
               COUNT(DISTINCT CASE WHEN generation_batch_id LIKE 'streaming%' THEN generation_batch_id END) AS streaming_batches,
               MAX(processing_timestamp) AS last_ingest
        FROM {STORAGE.source_table(table_key)}
    """).first()
    gap = "never" if row["last_ingest"] is None else f"{(NOW - row['last_ingest']).total_seconds():.0f}s ago"
    print(
        f"source_{table_key}: rows={row['total_rows']:,} | from stream={row['streaming_rows'] or 0:,} "
        f"in {row['streaming_batches'] or 0} batches | last ingest: {gap}"
    )

# 2) Streaming checkpoint progress (latest rows)
print("\nstreaming_generation_checkpoint (latest rows):")
spark.sql(f"""
    SELECT batch_sequence, events_in_batch, cumulative_events, generation_status, updated_at
    FROM {STORAGE.audit_table('streaming_generation_checkpoint')}
    ORDER BY updated_at DESC LIMIT 5
""").show(truncate=False)

# 3) Live discrepancy flow (logged by the streaming producer under stream-* run ids)
print("Live discrepancies since the stream started:")
spark.sql(f"""
    SELECT discrepancy_type, COUNT(*) AS logged
    FROM {STORAGE.audit_table('generation_discrepancy_log')}
    WHERE generation_batch_id LIKE 'stream-%'
    GROUP BY discrepancy_type ORDER BY logged DESC
""").show(truncate=False)

# 4) Simulated topic backlog (files + events written to the volume topic)
topic_dir = STORAGE.topic_path()
files = sorted(f for f in os.listdir(topic_dir) if f.endswith(".jsonl")) if os.path.isdir(topic_dir) else []
events_written = sum(1 for f in files for _ in open(os.path.join(topic_dir, f), encoding="utf-8"))
print(
    f"topic: files={len(files)} | events written={events_written:,} | "
    f"first={files[0] if files else '-'} | latest={files[-1] if files else '-'}"
)

# COMMAND ----------

# DBTITLE 1,Expected output
# MAGIC %md
# MAGIC ## Expected output
# MAGIC
# MAGIC * Per event table: total rows (seeded 12-month history + live stream), the streaming share (`generation_batch_id LIKE 'streaming%'`) with batch count, and seconds since the last ingest (single- to double-digit seconds while `02` runs).
# MAGIC * `streaming_generation_checkpoint`: recent RUNNING rows (one per micro-batch) and a COMPLETED marker after a graceful shutdown.
# MAGIC * Live-discrepancy flow grouped by type (rows logged by the streaming producer under `stream-*` batch ids), and the simulated topic backlog (batch files + total events written).
# MAGIC
# MAGIC **Next**: stop the stream and run `09_generation_audit` for the full audit rollup.

# COMMAND ----------

