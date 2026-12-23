# Execution Guide

## Prerequisites

* Databricks Free Edition workspace with **serverless** compute.
* Unity Catalog: current catalog `workspace`; permission to create schemas, a volume, and tables.
* Project checked out in the Git folder `/Workspace/Repos/prexa.patel@kenexai.com/E-Commerce-Amazon` (the original copy at `/Users/prexa.patel@kenexai.com/ecommerce_data_generation/` remains as an untouched reference). Notebooks locate the project root by walking up from their own directory, so any clone or copy of the project works; modules are namespace packages, no `__init__.py` needed.
* PyYAML is available (verified); **Faker is NOT needed** — realistic values come from embedded pools.

## Environments (DEV / UAT / PROD)

Each notebook selects its environment with the `environment` dropdown widget (default `dev`); job runs pass the same name as a parameter. `config_loader.load_config(environment=...)` deep-merges the matching overlay (`config/dev.yaml`, `config/uat.yaml`, `config/prod.yaml`) over the base `config/config.yaml` — only the differences are declared in the overlay, everything else is inherited:

| Environment | Profile | Data volume | Schemas / volume |
| --- | --- | --- | --- |
| dev | small | 10% | `ecommerce_source_dev` / `ecommerce_audit_dev` / `ecommerce_gen_files_dev` |
| uat | uat (0.25) | 25% | `ecommerce_source_uat` / `ecommerce_audit_uat` / `ecommerce_gen_files_uat` |
| prod | large | 100% | `ecommerce_source_prod` / `ecommerce_audit_prod` / `ecommerce_gen_files_prod` |

A **write-guard** is enforced after all config merging: any `*_prod` storage name requires `environment="prod"` to have been passed explicitly (otherwise `PermissionError`), and a selected environment's storage names must carry its `_<env>` suffix (otherwise `ValueError`). No code path can reach production schemas by accident, and runs without an environment keep the legacy unsuffixed base schemas. **Production data generation is always a deliberate, explicit action** — never triggered automatically by any pipeline.

## Configuration

`config/config.yaml` is the single source of truth (10 sections: project, execution_profiles, dataset_volumes, streaming, discrepancies, storage, generation, api, cdc, historical).

* **Volume profiles**: `default` stores 100% targets (~3.60M finite records); profile multipliers: small 0.10 (dev), uat 0.25, medium 0.50 (legacy default; the originally delivered run), large 1.00 (prod). Streaming is uncapped by design.
* Change a profile or per-dataset volume in `execution_profiles` / `dataset_volumes`; effective volumes are computed by `config_loader.get_effective_volumes` and validated before any run (`config_validator.validate_or_raise`).
* Discrepancy rates, stream intervals, batch sizes, seeds, and the historical window (default 2026-01-01 → 2026-12-31) are all config-driven.

## Finite pipeline — run order

Run the notebooks (in `notebooks/data_generation/`, `notebooks/streaming/`, `notebooks/validation/`) in this order (each is resume-safe: per-batch JSON checkpoints; already-complete datasets are skipped and audited `SKIPPED_ALREADY_COMPLETE`):

1. **00_environment_setup** — schemas, UC volume, all 23 tables (idempotent; safe to rerun).
2. **01_master_data_generation** — clean refs + dirty source customers/products/vendors, plus the 12-month historical seed into the event tables (250,000 orders = 510,000 item-grain rows, 255,000 transactions, 255,000 wishlist events).
3. **04_cdc_source_generation** — `source_shipments` (business shipment table).
4. **05_cdc_event_generation** — `source_shipment_cdc_events` (I/U/D change records).
5. **06_api_data_generation** — mock API JSONL backing stores in volume `api_mock/`.
6. **07_api_data_ingestion** — full pull + incremental (`updated_since`) append into `source_products_api` / `source_customers_api`, per-page audit.
7. **08_batch_data_generation** — vendor catalog, inventory, vendor offers, coupons.
8. **09_generation_audit** — audit rollup (read-only).
9. **10_discrepancy_summary** — discrepancy rollup vs targets (read-only).

The **sequential Lakeflow job** `Ecommerce Data Generation - Finite Pipeline (Sequential)` (id 217357133237029) automates 00 → 01 → 04 → 05 → 06 → 07 → 08 → 09 → 10 with concurrency 1, running the **Git-folder** copies of the notebooks. It takes one job parameter, **`environment`** (default `dev`): the selected environment flows into every task, so the same job serves DEV/UAT/PROD against fully isolated schemas and volumes. Notebook **02 is intentionally excluded** — it runs indefinitely and stays a manual, interactive action (as does read-only monitoring notebook 03).

**Manual alternative (no job)**: open each notebook in the Git folder, pick the environment in its `environment` dropdown, and run them in the order above — the semantics, checkpoints, and audit trail are identical to a job run.

## Continuous streaming — notebook 02 (the single trigger point)

Generation and ingestion happen in **one continuous process**. Run the cells top to bottom:

1. **Setup** — loads config, ensures schemas/volume, loads id pools (customers/products/orders/shipments), builds the generator, topic writer, consumer, and checkpoint recorder.
2. **Wiring validation** — READ-ONLY: generates one in-memory micro-batch, checks the JSON round-trip and that every event field fits the consumer's union schema. **Nothing is written.**
3. **TRIGGER POINT cell** — starts the stream and **blocks**: ~200 mixed events every 5s into the simulated topic; an availableNow-triggered Structured Streaming pass runs every 10 seconds (serverless does not support `processingTime` triggers) and appends them to the four `source_*_events` tables, so new events are visible within seconds.

**Stop**: interrupt the cell — the run shuts down gracefully (discrepancies flushed, COMPLETED checkpoint written, consumer stopped). **Resume**: run the cell again — the producer continues at the next batch sequence; the consumer checkpoint prevents re-ingestion. **Caps**: unlimited by default; set `streaming.maximum_runtime_minutes` or `streaming.maximum_events` to bound a run. **Reset**: see troubleshooting.md (clear `raw_topic/`, `raw_topic_staging/`, `streaming_consumer/`, `streaming_producer/` and truncate `streaming_generation_checkpoint`).

## Monitoring — notebook 03 (read-only)

Run any time — including while 02 streams: per-table growth and freshness (seconds since last ingest), streaming checkpoint progress, live discrepancy flow, and simulated-topic backlog. It never starts, stops, or writes anything.

## Re-running and resetting

* **Bigger volumes**: edit config; completed datasets are skipped — delete the dataset's checkpoint file in volume `checkpoints/` (or project `.checkpoints/<env>/`, e.g. `.checkpoints/uat/`; a legacy unsuffixed environment uses the `.checkpoints/` root) to regenerate that dataset.
* **Full rebuild (legacy unsuffixed environment)**: drop schemas `ecommerce_source` / `ecommerce_audit` and the volume, rerun 00 → 10. Per environment: drop the matching `ecommerce_source_<env>` / `ecommerce_audit_<env>` schemas and `ecommerce_gen_files_<env>` volume, then rerun 00 → 10 with that environment selected.
* **Streaming reset**: stop 02 and follow the reset procedure in troubleshooting.md — never delete topic files alone while keeping the consumer checkpoint (or vice versa).

## Known audit artifacts (honest trail — expected, not errors)

* `customers_smoketest` rows: development smoketest (COMPLETED 122 records / 2 FAILED / 1 SKIPPED / orphan RUNNING markers).
* `products_api` / `customers_api` orphan `RUNNING` markers: interrupted extraction attempts during notebook-07 development.
* Notebook 09 surfaces all of these deliberately; nothing is hidden or repaired.

## Expected totals at medium profile (with intentional +2% duplicates)

| Dataset | Rows | Distinct keys |
| --- | --- | --- |
| source_customers | 25,500 | 25,000 |
| source_products | 5,100 | 5,000 |
| source_vendors | 1,020 | 1,000 |
| source_orders_events | 510,000 | 250,000 orders (item-grain) |
| source_transactions_events | 255,000 | 250,000 |
| source_wishlist_events | 255,000 | 250,000 |
| source_shipments | 255,000 | 250,000 |
| source_shipment_cdc_events | 130,066 | 125,000 |
| source_products_api | 5,200 | 5,000 (+200 incremental) |
| source_customers_api | 26,000 | 25,000 (+1,000 incremental) |
| source_vendor_catalog | 51,000 | 50,000 |
| source_inventory | 51,000 | 50,000 |
| source_vendor_offers | 10,200 | 10,000 |
| source_coupons | 5,100 | 5,000 |

Distinct keys hit the configured targets exactly; the surplus rows are the configured duplicate discrepancies. The streaming tables continue growing while notebook 02 runs (uncapped). At dev/uat/prod the same tables carry exactly 10% / 25% / 100% of the 100% targets (e.g. 5,000 / 12,500 / 50,000 distinct customers).
