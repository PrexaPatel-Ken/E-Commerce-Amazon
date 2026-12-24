# E-commerce Data Generation Platform

A fully configurable, Amazon-like **source-data generation platform** for Databricks Free Edition: master data, 12-month transactional history, CDC events, mock-API datasets, batch datasets, and a continuous simulated-Kafka event stream — with configurable dirty-data (discrepancy) injection, a complete audit trail, and DEV/UAT/PROD environment isolation driven entirely by configuration.

**Scope**: source + ingestion layer only (no Silver/Gold transformations, no KPIs, no dashboards — by design). See `documentation/architecture.md` for the full architecture.

## What it generates

* 18 `source_*` Delta tables (customers, products, vendors, orders/transactions/wishlist events, shipments + CDC events, 2 mock-API tables, 4 batch datasets) + 3 clean `ref_*` reference tables.
* 7 configurable discrepancy types (nulls, duplicates, invalid FKs, bad formats, business-rule violations, late arrivals, conflicting updates) — every injected defect logged to `generation_discrepancy_log`, nothing repaired.
* 5 audit tables: full honest trail (RUNNING markers, FAILED/SKIPPED outcomes, per-batch checkpoints, per-page API audit).
* Continuous streaming: one process produces ~200 mixed events every 5s into a UC-volume simulated topic and a Structured Streaming query appends them to the event tables within seconds.

## Repository structure

```
├── notebooks/
│   ├── data_generation/   # 00, 01, 04, 05, 06, 07, 08 (finite pipeline, in order)
│   ├── streaming/         # 02 (trigger cell blocks; manual only), 03 (read-only monitor)
│   └── validation/         # 09, 10 (read-only rollups)
├── common/                 # 9 shared engine modules (config, ids, pools, discrepancies,
│                           #   audit, logging, centralized schemas, validation checks)
├── kafka_streaming/        # live event generator, topic writer, streaming consumer, checkpoints
├── cdc/                     # shipment source + CDC change simulation
├── api/                     # offline mock API server, pagination, extractors, generators
├── batch/                   # vendor catalog / inventory / offers / coupons generators
├── config/
│   ├── config.yaml          # base configuration - single source of truth
│   ├── dev.yaml             # DEV overlay (10% volumes, *_dev schemas)
│   ├── uat.yaml             # UAT overlay (25% volumes, *_uat schemas)
│   └── prod.yaml            # PROD overlay (100% volumes, *_prod schemas)
├── tests/                   # pytest: unit, integration, data-quality
├── documentation/           # architecture, execution guide, data dictionary, troubleshooting, security + deployment guides
├── .github/workflows/       # ci.yml + deploy-dev/uat/prod.yml
├── databricks.yml           # Declarative Automation Bundle (optional deployment path)
├── requirements.txt
└── README.md
```

## Environments & branching

One Databricks Free Edition workspace; environments are isolated by **UC schemas and volume suffixes** (`ecommerce_source_dev/_uat/_prod`, `ecommerce_audit_dev/_uat/_prod`) selected via the `environment` parameter — never hardcoded paths.

| Environment | Branch | Volume profile | Purpose |
| --- | --- | --- | --- |
| DEV | `develop` | 10% (small) | fast development loops |
| UAT | `uat` | 25% | meaningful validation at reduced scale |
| PROD | `main` | 100% (large) | full-scale production data |

Promotion flow — the same approved commit moves forward, only the env overlay changes:

```
feature/* ──PR──► develop (DEV) ──PR──► uat (UAT) ──PR──► main (PROD, manual approval)
```

## Running

Finite pipeline (notebooks in order; resume-safe — completed datasets are skipped):

`00_environment_setup` → `01_master_data_generation` → `04_cdc_source_generation` → `05_cdc_event_generation` → `06_api_data_generation` → `07_api_data_ingestion` → `08_batch_data_generation` → `09_generation_audit` → `10_discrepancy_summary`

Streaming: run `02_kafka_streaming_generation` cells top-to-bottom; the **TRIGGER POINT cell** (cell 4) blocks and streams until interrupted (graceful shutdown; resumable; unlimited by default). Monitor with `03_kafka_event_ingestion` (read-only) at any time.

Full details: `documentation/execution_guide.md`.

## Testing & CI/CD

* `pytest` suites run offline (no live workspace needed): config layering + PROD write-guard, generator utilities, discrepancy buffer, wiring checks, and data-quality rules.
* GitHub Actions: CI on every PR/push (lint, syntax, YAML validation, unit tests); CD promotes merges to `develop`/`uat`/`main` with a manual approval gate on PROD. Deployment never auto-runs production data generation.
* Deployment, rollback, and the end-to-end readiness checklist: `documentation/deployment_guide.md`.

## Security

No credentials in code or config. All machine auth uses GitHub Secrets (workspace host + personal access token). See `documentation/security_guide.md`.

## Free Edition constraints

Serverless compute only; one workspace/catalog; Jobs limited to 5 concurrent tasks; Git folders HTTPS-only; authentication is user-identity based (no service principals/SSO). The platform has zero paid-feature dependencies — storage is Unity Catalog schemas + one managed volume per environment.
