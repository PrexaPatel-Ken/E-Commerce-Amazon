# E-commerce Data Generation Platform — Architecture

## Purpose

A fully configurable, Amazon-like e-commerce **source-data generation platform** on Databricks Free Edition. It generates master data, a 12-month transactional history, CDC events, mock-API datasets, and batch datasets — with configurable dirty-data (discrepancy) injection, a complete audit trail, and a continuous simulated-Kafka event stream. **Source layer only by design**: no Silver/Gold transformations, no KPIs, no dashboards.

## Design principles

1. **`config/config.yaml` is the single source of truth** — volumes, rates, intervals, seeds, storage. No hardcoded generation values in code; the validator (`config_validator.py`) gates execution.
2. **Simulation honesty, always stated** — there is no real Kafka, no Debezium, no running API server. Simulations are documented in every module docstring, notebook, and this doc; production differences are listed below.
3. **Source layer only** — every dataset lands once in `workspace.ecommerce_source`; no MERGE/repair/dedup steps are performed anywhere.
4. **Audit everything, repair nothing** — every run writes audit rows; every injected discrepancy is logged. Dirty records are kept, never cleaned.
5. **Restartable by construction** — per-batch JSON checkpoints, idempotent table creation, append-only simulated topic with write-once files.
6. **Deterministic when seeded** — per-dataset/per-batch RNG derived from `project.random_seed` (42) makes regeneration reproducible at the same profile.

## Component layout

```
ecommerce_data_generation/
├── config/config.yaml          # single source of truth (10 sections)
├── common/                     # shared engine + utilities
│   ├── config_loader.py        # YAML load, deep-merge, effective volumes
│   ├── config_validator.py     # type/range validation before any run
│   ├── id_generator.py         # prefixed ids, dataset_seed, coupon codes
│   ├── data_generator_utils.py # name/city/email/category pools, TimestampSampler, GenerationContext
│   ├── discrepancy_generator.py# DiscrepancyBuffer (7 discrepancy types)
│   ├── audit_logger.py         # RUNNING + terminal audit rows, utcnow()
│   ├── logging_utils.py        # unified logging setup
│   ├── storage_utils.py        # SOURCE/REF/AUDIT schemas, tables, volume, checkpoints
│   └── validation_utils.py     # read-only physical checks (never repairs)
├── kafka_streaming/            # streaming engine
│   ├── streaming_event_generator.py  # historical seed builders + StreamingEventGenerator (live micro-batches)
│   ├── streaming_event_writer.py      # StreamingEventWriter (topic files) + StreamingEventConsumer (Structured Streaming)
│   └── streaming_checkpoint.py        # streaming_generation_checkpoint rows
├── cdc/                        # shipment source + CDC events + checkpoints
├── api/                        # MockApiServer, pagination, extractor, generators
├── batch/                     # vendor pools + catalog/inventory/offers/coupons builders + orchestrator
├── notebooks/                 # 00–10 (see execution_guide.md)
├── documentation/             # this set
└── .checkpoints/              # workspace-file checkpoint fallback
```

## Storage layout

* Catalog `workspace`, schema **`ecommerce_source`** (18 physical `source_*` tables + 3 `ref_*` tables), audit schema **`ecommerce_audit`** (5 tables).
* All table schemas are centralized in `storage_utils.py`: `SOURCE_SCHEMAS` (15 keys), `REF_SCHEMAS` (3), `AUDIT_SCHEMAS` (5); physical source names are `source_` + key.
* UC volume **`workspace.ecommerce_source.ecommerce_gen_files`**: `checkpoints/` (generation resume), `raw_topic/` (simulated Kafka topic), `raw_topic_staging/` (atomic file staging), `api_mock/` (mock API JSONL backing stores), `streaming_producer/` + `streaming_consumer/` (streaming state).

## Generation engine (common core)

`DatasetGenerator` drives every finite dataset: batched row building via a `row_builder(ctx, offset, count)` callback, a `GenerationContext` per batch (deterministic RNG via `dataset_seed(base_seed, dataset_name, batch_seq)`; `ctx.hit("rate_key")` for discrepancy decisions; `ctx.log(record_id, "type", description)` to the discrepancy buffer), centralized injection of meta columns (`ingestion_timestamp`, `processing_timestamp`, `generation_batch_id`), batch-level duplicate injection at the `duplicate_records` rate, JSON checkpoints per batch, and audit `RUNNING` + terminal rows per run. On exception it writes a `FAILED` audit row with the error message, then re-raises; already-complete datasets are skipped with `SKIPPED_ALREADY_COMPLETE`.

## Streaming design (notebook 02 — one continuous process)

Generation and ingestion are **one process**, like Instagram likes reflecting instantly:

1. **Producer loop** — `StreamingEventGenerator.generate_micro_batch` builds a mixed batch (order/transaction/wishlist/shipment at 40/30/20/10 weights) every `generation_interval_seconds` (5s), `events_per_micro_batch` (200) events, referencing **real ids** from the master/event tables (pools loaded in setup).
2. **Simulated Kafka transport** — `StreamingEventWriter` serializes each micro-batch to one JSONL file, staged in `raw_topic_staging/` and atomically renamed into `raw_topic/` (`batch_######.jsonl`). Topic files are write-once — mirroring Kafka topic immutability; the streaming file source only ever sees complete files.
3. **Consumer** — `StreamingEventConsumer` runs a Spark Structured Streaming query with `trigger(processingTime="10 seconds")` (NOT AvailableNow), reading the topic directory with a **union (superset) schema** of all four event shapes plus the `event_type` routing key. `foreachBatch` routes each row by `event_type` and appends to `source_orders_events`, `source_transactions_events`, `source_wishlist_events`, `source_shipments_events`, stamping `ingestion_timestamp`/`processing_timestamp` and `generation_batch_id = "streaming-<batch>"` — new events land in the Delta tables within seconds.
4. **Dual checkpoints** — producer state in `streaming_generation_checkpoint` (one RUNNING row per micro-batch, cumulative events, final COMPLETED marker; resume at next batch sequence); consumer state in the volume `streaming_consumer/` (Spark `checkpointLocation`, prevents re-ingestion of processed topic files).
5. **Graceful shutdown & caps** — interrupt stops producer and consumer cleanly (flushes discrepancies, writes the COMPLETED marker); `maximum_runtime_minutes` / `maximum_events` bound a run when configured (null = unlimited, the default).

Historical seed (notebook 01) and live events share the same tables, so the stream is a continuation of the 12-month history.

## CDC design

`shipment_source_generator` builds `source_shipments` as a business table; `cdc_event_capture` then simulates change data capture over it: I/U/D operations (~20/70/10 mix), old/new values, monotonically increasing `event_sequence`, plus out-of-order, duplicate, late-arriving, and invalid-reference events at the configured rates. `cdc_generation_checkpoint` keeps one row per batch plus a COMPLETED marker for restart. **No Silver MERGE is performed** — CDC events are delivered as source data only.

## API design

Offline mock (no web server): `MockApiServer` serves paginated JSON from JSONL backing stores in volume `api_mock/` (`get_page(page, size, updated_since)` with simulated latency); `ApiExtractor` handles pagination and retries. Notebook 06 generates the backing stores (audited as `api_generation`); notebook 07 performs a full pull and an incremental pull (`updated_since`), appending to `source_products_api` / `source_customers_api` with one `api_extraction_audit` row per page (audited as `api`).

## Batch design

`load_batch_pools` reads real vendor/product ids from the reference tables; schema-specific row builders (catalog, inventory, offers, coupons) apply markup/discount/window/business rules and their own corruption branches; `batch_ingestion` orchestrates the four datasets with per-dataset failure isolation (one dataset failing does not stop the others).

## Discrepancy framework

Seven independently configurable types (defaults: null 2%, duplicates 2%, invalid FK 1%, incorrect format 1%, invalid business value 1%, late-arriving 2%, conflicting update 1%). Clean `ref_*` tables are generated first; dirty `source_*` variants are produced on top. Every injected issue is logged to `generation_discrepancy_log` (discrepancy_type, record_id, source_dataset, description, severity LOW/MEDIUM/HIGH, batch id). **Nothing is ever repaired.** Measured vs configured rates are reported by notebook 10 and the validation suite.

## Audit model (honest trail)

`data_generation_audit` gets a `RUNNING` start-marker row plus a terminal row (`COMPLETED` / `FAILED` / `SKIPPED_ALREADY_COMPLETE`) per dataset run. Interrupted runs leave orphan `RUNNING` markers; failures keep their `error_message`. Notebook 09 displays all of it rather than hiding it. When selecting the latest row per dataset, RUNNING start-markers must lose the tiebreak (see troubleshooting.md).

## Simulation vs production

| Simulated here | Production equivalent |
| --- | --- |
| JSONL files in a UC volume topic directory | real Kafka topic (broker, partitions, offsets, consumer groups) |
| in-notebook Python producer loop | service-side producers (order/payment/fulfillment services) |
| app-generated CDC records with synthetic sequences | Debezium/log-based CDC from an operational database |
| in-notebook mock API over JSONL | real vendor APIs with auth, rate limits, contracts |
| files processed in order; write-once batch files | Kafka delivery semantics, transactions, compaction |

Only the transport and producers are simulated — event shapes, schemas, discrepancy handling, and audit are production-shaped.

## Free Edition constraints (verified)

Serverless compute only; **Faker is not installed** (realistic values come from embedded pools in `data_generator_utils.py`); PyYAML 6.0.3 available (config.yaml path); job concurrency 1; UC managed tables and volumes supported; workspace-file checkpoint fallback when the volume is unavailable.

## Medallion readiness

The source layer is deliberately ready for a later Silver/Gold build: typed centralized schemas, event/business timestamps, batch ids on every row, a discrepancy log that enumerates every defect (a ready-made validation rules source), CDC events carrying old/new values + sequences (Type-2 SCD-ready), and append-only event tables amenable to streaming Silver MERGE. Implementing Silver/Gold is out of scope by decision.
