# Troubleshooting

Real issues encountered while building and running this platform, with the fixes that shipped — plus general guidance. Symptom-first ordering.

## Generation & notebooks

**Rerunning a notebook after editing a module keeps using the OLD code.**
The notebook REPL caches imports. Fix: the setup cells of notebooks 02/07/08 contain an `importlib.reload` guard for their engine modules. If you add modules to a notebook's imports, extend that guard — or restart the notebook's compute before rerunning.

**A failed batch leaves the dataset half-generated.**
By design: checkpoints are per batch, the audit row is `FAILED` with the error message, and rerunning the notebook resumes at the failing batch (completed datasets are `SKIPPED_ALREADY_COMPLETE`). Find the failure with notebook 09, fix the cause, rerun the notebook. Never delete table rows manually — the resume logic will re-append correctly from the checkpoint.

**`SKIPPED_ALREADY_COMPLETE` when you wanted a regeneration.**
Delete the dataset's checkpoint file in volume `checkpoints/` (or the project `.checkpoints/` fallback) and rerun. To rebuild everything: drop the schemas and volume, rerun 00.

**Checkpoints landed in `.checkpoints/` instead of the volume.**
`StorageUtils` falls back to workspace files when the volume is unavailable in that session. Both locations work for resume — but after an environment issue, check both before assuming a dataset is incomplete.

## Streaming (notebooks 02 / 03)

**`RuntimeError: volume not available` from `topic_path()`.**
`volume_ok` is per-session state: only `ensure_volume()` sets it. Any session that builds `StreamingEventWriter`/`StreamingEventConsumer` must call `STORAGE.ensure_volume()` (idempotent) first — notebook 02's setup cell does. If you extract the streaming code elsewhere, keep that call.

**The stream did not pick up the TRIGGER POINT cell — nothing is flowing.**
Run the notebook cells in order: setup → wiring validation (no-write) → TRIGGER POINT. The trigger cell **blocks** by design; it streams ~200 events every 5 seconds, and the consumer appends within its 10-second availableNow pass. Notebook 03 (read-only) shows per-table freshness and topic backlog — run it beside 02 to confirm flow.

**Interrupted the stream harshly (cluster stopped, not a cell interrupt).**
No data loss: topic files are write-once and the consumer checkpoint (`streaming_consumer/` in the volume) records processed files; the producer resumes at the next batch sequence from `streaming_generation_checkpoint`. Just run the TRIGGER POINT cell again. Only the last in-flight micro-batch's audit rows may be absent.

**Resetting the stream from scratch.**
Stop notebook 02 first. Then clear **all four** in the volume — `raw_topic/`, `raw_topic_staging/`, `streaming_consumer/`, `streaming_producer/` — and truncate `ecommerce_audit.streaming_generation_checkpoint` (or delete its rows). Never clear only the topic or only the consumer checkpoint: a stale consumer checkpoint with fresh topic files silently skips everything; the reverse re-ingests.

**`[INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED]` from the TRIGGER POINT cell.**
Serverless compute does not support `processingTime` triggers for Structured Streaming. The consumer therefore runs one `trigger(availableNow=True)` pass per `consumer_trigger_interval_seconds`, driven by the producer loop (`StreamingEventConsumer.run_once()`); each pass drains the topic files not yet covered by the consumer checkpoint and terminates on its own. Do not switch back to a continuous `processingTime` query on serverless — it fails at query start.

**Consumer complains an active query with the same name exists.**
`StreamingEventConsumer.run_once()` stops a previous query with the same `query_name` before starting, and never starts a new pass while the previous one is still active — this should not surface. If it does (e.g. two notebooks streaming), stop one; Free Edition is not built for parallel stream consumers of one topic.

## Validation & checks (validation_utils.py, notebooks 09/10)

**Latest-row-per-dataset queries return the RUNNING marker instead of the terminal row.**
RUNNING start markers can tie or slightly postdate the terminal row. Tiebreak: `ORDER BY CASE WHEN generation_status = 'RUNNING' THEN 1 ELSE 0 END, generation_start_timestamp DESC` (RUNNING loses). Notebook 09 does this; copy it in ad-hoc queries.

**`bad_email_count` reported ~100% bad on clean emails.**
Two compounding bugs, both fixed in `validation_utils.py`: (1) `{2,}` inside an f-string literal is parsed as a replacement field — must be `{{2,}}`; (2) prefer backslash-free character classes (`[.]` not `\.`) to avoid SQL/Java regex escaping ambiguity in RLIKE. Verified post-fix: ref 0 / source 1.000% / api 1.058%.

**`null_counts` raised CAST_INVALID_INPUT on a DOUBLE/DATE column.**
`= ''` is only valid for strings. `null_counts` is now type-aware (schema inspection); in ad-hoc SQL use plain `IS NULL` for non-string columns.

**`pyspark.sql.functions.round` used on a plain Python float raises.**
Use builtin `round()` for Python scalars, `F.round` only for Columns. (Fixed in notebook 10's generator: imported as `spark_round` for Column use.)

**A strict coupon-code regex flags most codes as bad.**
Codes are `WORD + index + 5 alnum` where the index is padded to at least 3 digits — **4 digits for index ≥ 1000** (e.g. `HOLIDAY005FMV6J` vs `FLASH01316K5L`). Correct pattern: `^[A-Z]+[0-9]{3,}[A-Z0-9]{5}$`. Real format violations are ~0.7%, not 78%.

**`SHOW TABLES LIKE '%keyword%'` returns nothing.**
`LIKE` is a shell glob here, not a substring match. Use `system.information_schema.tables` with `table_name ILIKE '%keyword%'` or the workspace table search.

## Data questions (expected behavior, not errors)

**Source tables have ~2% duplicate PKs.**
Intentional (`duplicate_records` rate = 2%): `total rows = distinct keys × 1.02`. Distinct keys match the configured targets exactly (e.g. exactly 250,000 distinct `order_id`s at medium profile). Duplicate rows also amplify other measured rates slightly (e.g. reserved>available 2.02% vs the 1% injection) — the discrepancy log is the source of truth for what was injected.

**Some measured corruption rates are 0 in a dataset (e.g. orders `customer_id` FKs).**
Each dataset's corruption budget targets specific columns; e.g. customers are corrupted via nulls, not invalid FKs, so orders' customer FK checks are clean while product FK checks show ~1%. Check `generation_discrepancy_log` for the dataset to see what was actually injected.

**`customers_smoketest`, orphan `RUNNING` audit rows, 2 `FAILED` rows.**
Honest-trail artifacts from development (interrupted 07 attempts, an early smoketest). Kept deliberately; notebook 09 displays them. Do not delete — they are evidence of the resume/failure semantics working.

**API audit shows `generated` but `ingested = 0` for `api_generation`.**
Correct: `api_generation` writes backing stores to volume `api_mock/`; the `api` extraction run does the ingesting into `source_*_api` tables.

## Platform notes

* **Job concurrency**: Free Edition allows max 1 concurrent run — the provided Lakeflow job is sequential on purpose; notebook 02 is excluded from it because it never terminates on its own.
* **No Faker**: `pip install faker` is not available; realistic values come from the pools in `data_generator_utils.py`. Extend pools there rather than adding dependencies.
* **Schema/type rule**: `TimestampType` columns must hold `datetime.datetime` (never `date`); `DateType` must hold `date.date` (never datetime) — mixing them fails writes at odd places.
