# Data Dictionary

## Conventions

* Catalog `workspace`. Business tables in schema **`ecommerce_source`**; audit tables in schema **`ecommerce_audit`**. Physical source-table names are `source_` + key; reference tables are `ref_` + key.
* **`ref_*` tables are clean** (validation targets). **`source_*` tables are dirty by design**: ~+2% duplicate rows at the configured `duplicate_records` rate plus the seven configurable discrepancy types. Nothing is repaired.
* **Meta columns** (every `source_*` table, injected centrally by the generator): `ingestion_timestamp` (when the row landed), `processing_timestamp` (when it was processed), `generation_batch_id` (batch uuid for finite datasets; `streaming-<nnnnnn>` for live consumer-appended rows; the producer's discrepancy run id is `stream-<uuid8>`).
* **ID formats** (`id_generator.py`): prefixed 7-digit ids — `CUST`, `PROD`, `VEND`, `ORD`, `TRX`, `SHIP`, `WL`, `CTLG`, `INV`, `OFFR`, `CPN`; event/audit ids are UUIDs; `tracking_id` = `TRK` + 10 uppercase alphanumerics; `coupon_code` = `WORD` + index (padded to 3+ digits — 4 digits for index ≥ 1000) + 5 alphanumerics.
* Grain: `source_orders_events` is **item-grain** (one row per order line; `order_id` repeats ~2 rows/order; orders volume = distinct order_ids, order items = row count).

## Master data — clean reference tables

### ref_customers
| Column | Type | Description |
| --- | --- | --- |
| customer_id | string | PK, `CUST` + 7 digits |
| customer_name | string | Pooled first + last name |
| email | string | `first.lastNNNN@domain` from pooled domains |
| phone_number | string | 10-digit phone |
| city / state / country | string | Pooled locations (28 cities) |
| customer_type | string | Premium / Regular / New |
| registration_date | date | Within historical window |
| updated_at | timestamp | ≥ registration_date |

### ref_products
| Column | Type | Description |
| --- | --- | --- |
| product_id | string | PK, `PROD` + 7 digits |
| product_name | string | Adjective + category word |
| category / subcategory | string | 10 pooled categories |
| brand | string | Pooled brands |
| price | double | Category price range |
| rating | double | 1.0–5.0 |
| stock_status | string | In Stock / Out of Stock / Limited |
| created_at / updated_at | timestamp | updated_at ≥ created_at |

### ref_vendors
| Column | Type | Description |
| --- | --- | --- |
| vendor_id | string | PK, `VEND` + 7 digits |
| vendor_name | string | Pooled vendor name |
| email | string | Vendor contact email |
| city / state / country | string | Pooled locations |
| registration_date | date | Within historical window |
| vendor_status | string | Active / Inactive / Pending |

## Master data — dirty source tables

`source_customers`, `source_products`, `source_vendors` carry the same business columns as their `ref_*` twins (same names and types) **plus the three meta columns**. Configured corruptions: nulls (e.g. `email`, `vendor_name`), invalid FKs where applicable, format typos, business/range violations, `updated_at` < `registration_date` conflicts, and ~2% duplicate ids. See `generation_discrepancy_log` for the exact injected set per batch.

## Event tables (historical seed + live streaming appends)

### source_orders_events (item-grain)
| Column | Type | Description |
| --- | --- | --- |
| event_id | string | PK (UUID; ~2% duplicates by design) |
| order_id | string | `ORD` + 7 digits; repeats ~2 rows/order |
| customer_id / product_id | string | FKs to master tables (~1% invalid) |
| quantity | int | 1–5 (business violations possible) |
| order_amount | double | quantity × unit price (5–2000) |
| order_status | string | Placed / Confirmed / Shipped / Delivered / Cancelled / Returned (~1% typos) |
| order_timestamp | timestamp | Order placement (live: now−5s…−2h) |
| event_timestamp | timestamp | Event emit time (can precede order_timestamp — injected conflicts) |

### source_transactions_events
| Column | Type | Description |
| --- | --- | --- |
| event_id | string | PK (UUID) |
| transaction_id | string | `TRX` + 7 digits (~2% duplicates) |
| order_id / customer_id | string | FKs (order FK valid by design; invalid FKs target other datasets) |
| transaction_amount | double | ~2% late transactions; occasional negative/bad amount |
| payment_method | string | UPI / Credit Card / Debit Card / Cash on Delivery (~1% invalid e.g. Bitcoin) |
| payment_status | string | Success / Pending / Failed / Refunded |
| transaction_timestamp / event_timestamp | timestamp | >1 day late records at the late-arriving rate |

### source_wishlist_events
| Column | Type | Description |
| --- | --- | --- |
| event_id | string | PK (UUID) |
| wishlist_event_id | string | `WL` + 7 digits (~2% duplicates) |
| customer_id / product_id | string | FKs (~1% invalid product FKs) |
| activity_type | string | Add / Remove (~1% invalid) |
| event_timestamp | timestamp | Event time (live: now−1s…−5min) |

### source_shipments_events (live stream only; seeded by notebook 02)
| Column | Type | Description |
| --- | --- | --- |
| event_id | string | PK (UUID) |
| shipment_id | string | `SHIP` + 7 digits (live may use pooled shipment ids or `SHIP`+random 7–8 digits) |
| order_id / customer_id | string | FKs |
| tracking_id | string | `TRK` + 10 alphanumerics (may be null) |
| shipment_status | string | Statuses incl. injected typos (INTRANSIT, OUT FOR DELIVRY, DELEVERED, PICKED UP) |
| shipment_timestamp / event_timestamp | timestamp | Live: now−1h…−72h; late events up to 14 days |

## CDC table

### source_shipments (business table, CDC source)
| Column | Type | Description |
| --- | --- | --- |
| shipment_id | string | PK, `SHIP` + 7 digits (~2% duplicates) |
| order_id / customer_id | string | FKs (~1% invalid) |
| tracking_id | string | `TRK` + 10 (nulls at null rate) |
| shipment_status | string | Status domain (~1% typos) |
| delivery_date | date | Delivery date |
| created_at / updated_at | timestamp | Lifecycle timestamps |

### source_shipment_cdc_events
| Column | Type | Description |
| --- | --- | --- |
| change_id | string | PK (UUID) |
| shipment_id | string | FK to shipments (invalid refs ~1%) |
| operation | string | I / U / D (~20/70/10) |
| old_status / new_status | string | Before/after values |
| old_tracking_id / new_tracking_id | string | Before/after values |
| event_timestamp | timestamp | When the change occurred (out-of-order timestamps possible) |
| event_sequence | bigint | Monotonic sequence; duplicate + out-of-order events injected |

## API tables (mock server extraction)

### source_products_api / source_customers_api
Business columns mirror `ref_products` / `ref_customers` respectively (customers_api omits phone_number and country), plus:
| Column | Type | Description |
| --- | --- | --- |
| extraction_timestamp | timestamp | When the mock API page was pulled |

Plus the three meta columns. `generation_batch_id` records the extraction batch; per-page detail lives in `ecommerce_audit.api_extraction_audit`.

## Batch tables

### source_vendor_catalog
| Column | Type | Description |
| --- | --- | --- |
| catalog_id | string | PK, `CTLG` + 7 digits (~2% duplicates) |
| vendor_id / product_id | string | FKs to vendors/products (~1% invalid) |
| product_name | string | Product name (nulls) |
| category | string | Category |
| price | double | Vendor price = base × markup 0.85–1.15 (~1% bad) |

### source_inventory
| Column | Type | Description |
| --- | --- | --- |
| inventory_id | string | PK, `INV` + 7 digits (~2% duplicates) |
| vendor_id / product_id | string | FKs (~1% invalid) |
| available_quantity | int | 0–2000 (nulls; occasional negative — injected business violation) |
| reserved_quantity | int | 0 ≤ available (reserved > available rows injected) |
| last_updated | timestamp | Inventory update time |

### source_vendor_offers
| Column | Type | Description |
| --- | --- | --- |
| offer_id | string | PK, `OFFR` + 7 digits (~2% duplicates) |
| vendor_id / product_id | string | FKs (~1% invalid) |
| discount_percentage | double | 5–50 (nulls; >50 injected) |
| start_date / end_date | date | 7–120 day window (end < start conflicts injected) |
| offer_status | string | Active / Upcoming / Expired (~1% invalid) |

### source_coupons
| Column | Type | Description |
| --- | --- | --- |
| coupon_id | string | PK, `CPN` + 7 digits (~2% duplicates) |
| coupon_code | string | WORD + index (3+ digits) + 5 alnum; ~1% format violations |
| discount_percentage | double | 5–50 (out-of-range injected) |
| minimum_order_amount | double | 100–5000 (negative values injected) |
| expiry_date | date | +30–365 days (expired-but-ACTIVE conflicts injected) |
| coupon_status | string | Active / Inactive / Expired |

## Audit tables (schema `ecommerce_audit`)

### data_generation_audit — one RUNNING marker + one terminal row per dataset run
| Column | Type | Description |
| --- | --- | --- |
| generation_batch_id | string | Run id (batch uuid; `stream-<uuid8>` for the live producer) |
| dataset_name | string | Dataset key as generated |
| source_type | string | master_data / historical_seed / cdc / cdc_source / api_generation / api / batch_file |
| requested_record_count | bigint | Config target |
| generated_record_count | bigint | Rows produced (incl. duplicates) |
| ingested_record_count | bigint | Rows appended to the table (0 for api_generation backing stores) |
| discrepancy_record_count | bigint | Logged discrepancies for the run |
| generation_start_timestamp / generation_end_timestamp | timestamp | Run bounds |
| generation_status | string | RUNNING / COMPLETED / FAILED / SKIPPED_ALREADY_COMPLETE |
| error_message | string | Failure detail (FAILED rows) |

### generation_discrepancy_log — every injected dirty-data issue
| Column | Type | Description |
| --- | --- | --- |
| discrepancy_id | string | UUID |
| source_dataset | string | Dataset the row belongs to (seed datasets log as e.g. `orders_events`, not `_seed`) |
| record_id | string | Affected record's id |
| discrepancy_type | string | null_values / duplicate_records / invalid_foreign_keys / incorrect_formats / invalid_business_values / late_arriving_records / conflicting_updates |
| discrepancy_description | string | Human-readable detail |
| generated_timestamp | timestamp | Injection time |
| severity | string | LOW / MEDIUM / HIGH |
| generation_batch_id | string | Owning run (`stream-<uuid8>` for the live producer) |

### streaming_generation_checkpoint — producer state (notebook 02)
| Column | Type | Description |
| --- | --- | --- |
| checkpoint_id | string | UUID |
| batch_sequence | bigint | Micro-batch number (resume at last + 1) |
| events_in_batch / cumulative_events | bigint | Per-batch and running totals |
| last_batch_counts | string | JSON of per-event-type counts in the last batch |
| last_successful_write / updated_at | timestamp | Write times |
| generation_status | string | RUNNING per batch; COMPLETED on graceful stop |

### cdc_generation_checkpoint — CDC capture state (notebook 05)
Same shape as streaming_generation_checkpoint; `checkpoint_id` = `shipment_cdc_events`; one RUNNING row per batch plus a COMPLETED marker.

### api_extraction_audit — one row per mock API page pull
| Column | Type | Description |
| --- | --- | --- |
| extraction_id | string | UUID |
| api_name | string | products_api / customers_api |
| page_number | bigint | 1-based page |
| records_extracted | bigint | Rows on the page |
| updated_since | string | Incremental filter (null for full pulls) |
| extraction_timestamp | timestamp | Pull time |
| status | string | SUCCESS / FAILED |
| error_message | string | Failure detail |
