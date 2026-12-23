# Databricks notebook source
# DBTITLE 1,02 - Continuous Streaming Generation + Ingestion
# MAGIC %md
# MAGIC # 02 - Continuous Streaming Generation + Ingestion (one process)
# MAGIC
# MAGIC **Purpose**: THE continuous streaming session - generation and ingestion in a single process, like Instagram likes reflecting instantly. One notebook run holds (a) a Python producer loop that generates mixed order/transaction/wishlist/shipment events every `generation_interval_seconds` (5s, 200 events per micro-batch by default) and writes them as JSONL into the simulated Kafka topic (UC volume `ecommerce_gen_files/raw_topic`), and (b) an availableNow-triggered Spark Structured Streaming pass (run every `consumer_trigger_interval_seconds`; serverless compute does not support processingTime triggers) that picks up new topic files and appends routed rows into `source_orders_events`, `source_transactions_events`, `source_wishlist_events`, `source_shipments_events` - new events are reflected in the Delta tables within seconds. Streaming is uncapped by design (`maximum_runtime_minutes` / `maximum_events` are null = unlimited).
# MAGIC
# MAGIC **Prerequisites**: run `00_environment_setup` (volume + tables) and `01_master_data_generation` (customer/product pools + the 12-month seeded event history the stream appends to); `04_cdc_source_generation` supplies the shipment id pool.
# MAGIC
# MAGIC **How to run**: run the setup and wiring-validation cells, then run the **TRIGGER POINT** cell - it blocks and streams until interrupted (graceful shutdown) or until the configured maximum_runtime_minutes / maximum_events limits. `03_kafka_event_ingestion` monitors read-only while this runs.
# MAGIC
# MAGIC **Resumable**: topic batch files are write-once and numbered; the producer resumes at the next batch sequence from `streaming_generation_checkpoint`, and the consumer's Structured Streaming checkpoint prevents re-ingestion of already-processed topic files.
# MAGIC
# MAGIC **Simulation honesty**: there is no real Kafka - JSONL files in a UC volume directory stand in for the topic. Production differences: a real event bus (Kafka/Kinesis), service-side producers (order/payment/fulfillment services), connector-based ingestion, auth and partitioning. No Silver MERGE is performed anywhere (source layer only, by design).

# COMMAND ----------

# DBTITLE 1,Setup config, pools, and streaming components
# Setup: config, storage (volume ensured), FK pools, and the streaming components.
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
for _mod in ("kafka_streaming.streaming_event_generator", "kafka_streaming.streaming_event_writer",
             "kafka_streaming.streaming_checkpoint"):
    if _mod in sys.modules:
        importlib.reload(sys.modules[_mod])

from common import config_loader, config_validator, logging_utils
from common.audit_logger import utcnow
from common.data_generator_utils import load_id_pool
from common.discrepancy_generator import DiscrepancyBuffer
from common.id_generator import event_id, order_id as fmt_order_id
from common.storage_utils import StorageUtils
from kafka_streaming.streaming_checkpoint import StreamingCheckpoint
from kafka_streaming.streaming_event_generator import StreamingEventGenerator
from kafka_streaming.streaming_event_writer import StreamingEventConsumer, StreamingEventWriter

# Environment selection: interactive widget (default dev); job runs pass the
# same widget name as a task parameter to select the environment.
dbutils.widgets.dropdown("environment", "dev", ["dev", "uat", "prod"], "Environment")
ENVIRONMENT = dbutils.widgets.get("environment")

CONFIG = config_loader.load_config(environment=ENVIRONMENT)
config_validator.validate_or_raise(CONFIG)
logging_utils.setup_logging(CONFIG)
STREAM_CFG = CONFIG["streaming"]
VOLUMES = config_loader.get_effective_volumes(CONFIG)

STORAGE = StorageUtils(spark, CONFIG)
STORAGE.ensure_schemas()
STORAGE.ensure_volume()  # required: the simulated topic lives in the volume

POOLS = {
    "customers": load_id_pool(spark, STORAGE.ref_table("customers"), "customer_id"),
    "products": load_id_pool(spark, STORAGE.ref_table("products"), "product_id"),
    "orders": [fmt_order_id(i) for i in range(VOLUMES["orders"])],
    "shipments": load_id_pool(spark, STORAGE.source_table("shipments"), "shipment_id"),
}
GENERATOR = StreamingEventGenerator(CONFIG, POOLS)
WRITER = StreamingEventWriter(STORAGE, CONFIG)
CONSUMER = StreamingEventConsumer(spark, STORAGE, CONFIG)
CHECKPOINT = StreamingCheckpoint(spark, STORAGE, CONFIG)

print(
    f"Pools: customers={len(POOLS['customers']):,} products={len(POOLS['products']):,} "
    f"orders={len(POOLS['orders']):,} shipments={len(POOLS['shipments']):,}"
)
print(
    f"Producer: {STREAM_CFG['events_per_micro_batch']} events every {STREAM_CFG['generation_interval_seconds']}s | "
    f"Consumer pass: every {STREAM_CFG['consumer_trigger_interval_seconds']}s (availableNow)"
)
print(f"Topic: {STORAGE.topic_path()} | resume enabled: {STREAM_CFG['enable_streaming_resume']}")

# COMMAND ----------

# DBTITLE 1,Validate wiring without writing
# Wiring validation (READ-ONLY: nothing is written to the topic, tables, or audit).
import json as _json

_buffer = DiscrepancyBuffer()  # never attached -> never flushed -> nothing persisted
_sample_rows, _sample_counts = GENERATOR.generate_micro_batch(
    n=int(STREAM_CFG["events_per_micro_batch"]), batch_seq=0, batch_id="wiring-check", buffer=_buffer
)
_union_fields = {f.name for f in CONSUMER.union_schema().fields}
for _row in _sample_rows:
    _unknown = set(_row) - _union_fields
    assert not _unknown, f"event fields outside the consumer union schema: {_unknown}"
_round_trip = _json.loads(_json.dumps(_sample_rows[0], default=str))
print("sample batch:", _sample_counts, "| total:", len(_sample_rows))
print("union schema fields:", len(_union_fields))
print("JSON round-trip OK:", _round_trip["event_id"] == _sample_rows[0]["event_id"])
print("discrepancies detected in sample (kept in memory only):", len(_buffer))
print("Wiring validated - no data written. Proceed to the TRIGGER POINT cell below.")

# COMMAND ----------

# DBTITLE 1,TRIGGER POINT - start continuous streaming
# =============================== TRIGGER POINT ===============================
# Running this cell STARTS continuous streaming. It blocks this notebook's
# execution until interrupted (use the cell Stop/Interrupt button) for a
# graceful shutdown, or until maximum_runtime_minutes / maximum_events are
# reached when configured.
import time

MAX_RUNTIME_MIN = STREAM_CFG.get("maximum_runtime_minutes")
MAX_EVENTS = STREAM_CFG.get("maximum_events")
LOG_EVERY = int(STREAM_CFG["streaming_log_interval"])
INTERVAL = int(STREAM_CFG["generation_interval_seconds"])
BATCH_SIZE = int(STREAM_CFG["events_per_micro_batch"])
GRACEFUL = bool(STREAM_CFG["enable_graceful_shutdown"])
CONSUMER_EVERY = int(STREAM_CFG["consumer_trigger_interval_seconds"])

# Resume state (topic files are write-once; never overwrite history).
_last = CHECKPOINT.last()
batch_seq = int(_last.get("batch_sequence", -1)) + 1
cumulative = int(_last.get("cumulative_events", 0))
if _last:
    print(f"Resuming stream: next batch={batch_seq}, cumulative events so far={cumulative:,}")

stream_buffer = DiscrepancyBuffer()
stream_buffer.attach(spark, STORAGE)

print(
    f"Consumer: one availableNow pass every {CONSUMER_EVERY}s "
    f"(serverless-safe; checkpoint: {CONSUMER.checkpoint_dir})"
)
print(f"Streaming... {BATCH_SIZE} events / {INTERVAL}s. Interrupt this cell for a graceful shutdown.")

_run_id = f"stream-{event_id()[:8]}"
_started = utcnow()
_next_consume = time.monotonic()
try:
    while True:
        if WRITER.batch_written(batch_seq):  # never overwrite a topic file
            batch_seq += 1
            continue
        rows, counts = GENERATOR.generate_micro_batch(BATCH_SIZE, batch_seq, _run_id, stream_buffer)
        written = WRITER.write_batch(batch_seq, rows)
        cumulative += written
        CHECKPOINT.record(batch_seq, written, cumulative, counts)
        if batch_seq % LOG_EVERY == 0:
            stream_buffer.flush()
            _age = (utcnow() - _started).total_seconds() / 60
            print(
                f"batch {batch_seq}: +{written} events ({counts}) | "
                f"cumulative={cumulative:,} | runtime={_age:.1f}m"
            )
        if MAX_EVENTS and cumulative >= MAX_EVENTS:
            print(f"maximum_events={MAX_EVENTS} reached; stopping.")
            break
        if MAX_RUNTIME_MIN and (utcnow() - _started).total_seconds() >= MAX_RUNTIME_MIN * 60:
            print(f"maximum_runtime_minutes={MAX_RUNTIME_MIN} reached; stopping.")
            break
        if time.monotonic() >= _next_consume:
            CONSUMER.run_once()  # availableNow pass: ingest pending topic files
            _next_consume = time.monotonic() + CONSUMER_EVERY
        time.sleep(INTERVAL)
except KeyboardInterrupt:
    if not GRACEFUL:
        raise
    print("Interrupt received - shutting down gracefully...")
finally:
    stream_buffer.flush()
    if GRACEFUL:
        CONSUMER.run_once()  # final availableNow pass: drain files produced since the last poll
    CHECKPOINT.complete(batch_seq, 0, cumulative, {"stopped": True})
    if GRACEFUL:
        print(
            f"Stopped. cumulative events={cumulative:,} across {batch_seq + 1} batches. "
            f"(Append-only topic kept; consumer checkpoint: {CONSUMER.checkpoint_dir})"
        )

# COMMAND ----------

# DBTITLE 1,Expected behavior
# MAGIC %md
# MAGIC ## Expected behavior
# MAGIC
# MAGIC * Every ~5s the producer atomically appends one `batch_######.jsonl` file (200 mixed events: order/transaction/wishlist/shipment at 40/30/20/10) to the volume topic; within one ~10s consumer pass (availableNow) those events are appended (routed by `event_type`) to the four `source_*_events` tables with `generation_batch_id` = `streaming-<batch>`.
# MAGIC * `streaming_generation_checkpoint` gets one RUNNING row per micro-batch and a final COMPLETED marker on shutdown; live discrepancies are flushed to `generation_discrepancy_log` under the `stream-*` run id.
# MAGIC * Re-running this cell resumes at the next batch sequence (topic files are write-once) and the consumer checkpoint (`streaming_consumer` in the volume) prevents re-ingestion of processed files.
# MAGIC
# MAGIC **Next**: keep this running and open `03_kafka_event_ingestion` (read-only monitoring), or stop here and run `09_generation_audit`.

# COMMAND ----------


