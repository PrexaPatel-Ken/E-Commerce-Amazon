"""Configuration validator for the E-Commerce Data Generation Platform.

Validates types, ranges, and cross-field consistency of the centralized
configuration BEFORE any generation runs. Raises ``ValueError`` with a complete
list of problems when validation fails; logs warnings for non-fatal issues.
"""
from __future__ import annotations

import logging
import re
from datetime import date
from typing import Any, Dict, List, Tuple

logger = logging.getLogger(__name__)

REQUIRED_SECTIONS = [
    "project",
    "execution_profiles",
    "dataset_volumes",
    "streaming",
    "discrepancies",
    "storage",
    "generation",
    "api",
    "cdc",
    "historical",
]

DISCREPANCY_TYPES = [
    "null_values",
    "duplicate_records",
    "invalid_foreign_keys",
    "incorrect_formats",
    "invalid_business_values",
    "late_arriving_records",
    "conflicting_updates",
]

VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
VALID_WRITE_MODES = {"append", "overwrite"}
VALID_API_MODES = {"offline_mock"}
_IDENTIFIER = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]*$")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_fraction(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and 0.0 <= float(value) <= 1.0


def validate_config(config: Dict[str, Any]) -> Tuple[bool, List[str], List[str]]:
    """Validate the configuration.

    Returns:
        (ok, errors, warnings) - ``ok`` is True only when ``errors`` is empty.
    """
    errors: List[str] = []
    warnings: List[str] = []

    def check(condition: bool, message: str) -> None:
        if not condition:
            errors.append(message)

    # ------------------------------------------------------------------ sections
    for section in REQUIRED_SECTIONS:
        check(isinstance(config.get(section), dict), f"Missing or invalid section '{section}'")
    if len(errors) == len(REQUIRED_SECTIONS):
        return False, errors, warnings  # nothing usable; stop early

    # ------------------------------------------------------------------ project
    project = config.get("project", {})
    for field in ("project_name", "project_version", "environment", "timezone"):
        check(
            isinstance(project.get(field), str) and bool(project.get(field)),
            f"project.{field} must be a non-empty string",
        )
    check(_is_int(project.get("random_seed")), "project.random_seed must be an integer")
    check(
        str(project.get("logging_level", "")).upper() in VALID_LOG_LEVELS,
        f"project.logging_level must be one of {sorted(VALID_LOG_LEVELS)}",
    )
    check(isinstance(project.get("execution_mode"), str), "project.execution_mode must be a string")
    for flag in ("enable_data_discrepancies", "enable_audit_logging", "enable_resume_generation"):
        check(isinstance(project.get(flag), bool), f"project.{flag} must be a boolean")

    # --------------------------------------------------------- execution profiles
    profiles = config.get("execution_profiles", {})
    selected = profiles.get("selected_profile")
    multipliers = profiles.get("profiles", {})
    check(isinstance(selected, str), "execution_profiles.selected_profile must be a string")
    check(isinstance(multipliers, dict) and bool(multipliers), "execution_profiles.profiles must be a non-empty mapping")
    if isinstance(multipliers, dict):
        for name, factor in multipliers.items():
            check(
                isinstance(factor, (int, float)) and 0.0 < float(factor) <= 1.0,
                f"execution_profiles.profiles.{name} multiplier must be in (0, 1]",
            )
        check(
            selected in multipliers,
            f"execution_profiles.selected_profile '{selected}' not defined in profiles {sorted(multipliers)}",
        )

    # ------------------------------------------------------------ dataset volumes
    volumes = config.get("dataset_volumes", {})
    check(isinstance(volumes, dict) and bool(volumes), "dataset_volumes must be a non-empty mapping")
    for name, count in (volumes or {}).items():
        check(_is_int(count) and count > 0, f"dataset_volumes.{name} must be a positive integer")

    # ----------------------------------------------------------------- streaming
    streaming = config.get("streaming", {})
    check(isinstance(streaming.get("streaming_enabled"), bool), "streaming.streaming_enabled must be a boolean")
    check(
        streaming.get("streaming_execution_mode") in ("unlimited", "finite"),
        "streaming.streaming_execution_mode must be 'unlimited' or 'finite'",
    )
    check(isinstance(streaming.get("enable_unlimited_streaming"), bool), "streaming.enable_unlimited_streaming must be a boolean")
    for field in (
        "generation_interval_seconds",
        "events_per_micro_batch",
        "consumer_trigger_interval_seconds",
        "streaming_log_interval",
    ):
        check(_is_int(streaming.get(field)) and streaming.get(field, 0) > 0, f"streaming.{field} must be a positive integer")
    weights = streaming.get("event_type_weights", {})
    check(isinstance(weights, dict) and bool(weights), "streaming.event_type_weights must be a non-empty mapping")
    if isinstance(weights, dict) and weights:
        total = sum(float(v) for v in weights.values())
        check(abs(total - 1.0) <= 0.001, f"streaming.event_type_weights must sum to 1.0 (got {total:.3f})")
        for name, value in weights.items():
            check(_is_fraction(value) and value > 0, f"streaming.event_type_weights.{name} must be in (0, 1]")
    if streaming.get("enable_unlimited_streaming"):
        if streaming.get("maximum_runtime_minutes") is not None or streaming.get("maximum_events") is not None:
            warnings.append(
                "streaming.maximum_* values are ignored while enable_unlimited_streaming is true"
            )
    else:
        if streaming.get("maximum_runtime_minutes") is None and streaming.get("maximum_events") is None:
            warnings.append(
                "streaming is in finite mode but no maximum_runtime_minutes/maximum_events is set; "
                "generation would still run indefinitely"
            )
    for path_field in ("checkpoint_location", "consumer_checkpoint_location", "topic_location"):
        value = streaming.get(path_field)
        check(
            isinstance(value, str) and bool(value) and not value.startswith("/"),
            f"streaming.{path_field} must be a non-absolute (volume-relative) path string",
        )
    for flag in ("enable_graceful_shutdown", "enable_streaming_resume"):
        check(isinstance(streaming.get(flag), bool), f"streaming.{flag} must be a boolean")

    # -------------------------------------------------------------- discrepancies
    discrepancies = config.get("discrepancies", {})
    for dtype in DISCREPANCY_TYPES:
        spec = discrepancies.get(dtype)
        check(isinstance(spec, dict), f"discrepancies.{dtype} must be a mapping with 'enabled' and 'rate'")
        if isinstance(spec, dict):
            check(isinstance(spec.get("enabled"), bool), f"discrepancies.{dtype}.enabled must be a boolean")
            check(
                _is_fraction(spec.get("rate")),
                f"discrepancies.{dtype}.rate must be a number in [0, 1]",
            )

    # ------------------------------------------------------------------- storage
    storage = config.get("storage", {})
    for field in ("catalog_name", "schema_name", "audit_schema", "volume_name", "source_table_prefix"):
        value = storage.get(field)
        check(
            isinstance(value, str) and bool(value),
            f"storage.{field} must be a non-empty string",
        )
        if isinstance(value, str) and field != "source_table_prefix":
            check(
                bool(_IDENTIFIER.match(value)) and len(value) <= 255,
                f"storage.{field} '{value}' is not a valid Unity Catalog identifier",
            )
    check(
        storage.get("source_storage_type") in ("delta_managed", "delta"),
        "storage.source_storage_type must be 'delta_managed' (Free Edition) or 'delta'",
    )
    check(storage.get("file_format") == "delta", "storage.file_format must be 'delta'")
    check(
        isinstance(storage.get("partition_columns"), dict),
        "storage.partition_columns must be a mapping (empty is allowed)",
    )
    check(
        isinstance(storage.get("checkpoint_base_path"), str) and not storage.get("checkpoint_base_path", "").startswith("/"),
        "storage.checkpoint_base_path must be a volume-relative path string",
    )

    # ----------------------------------------------------------------- generation
    generation = config.get("generation", {})
    for field in ("generation_batch_size", "spark_partition_count", "retry_count", "retry_delay_seconds"):
        check(_is_int(generation.get(field)), f"generation.{field} must be an integer")
    check(_is_int(generation.get("generation_batch_size")) and generation.get("generation_batch_size", 0) > 0, "generation.generation_batch_size must be a positive integer")
    check(_is_int(generation.get("spark_partition_count")) and generation.get("spark_partition_count", 0) > 0, "generation.spark_partition_count must be a positive integer")
    check(_is_int(generation.get("retry_count")) and generation.get("retry_count", -1) >= 0, "generation.retry_count must be >= 0")
    check(_is_int(generation.get("retry_delay_seconds")) and generation.get("retry_delay_seconds", -1) >= 0, "generation.retry_delay_seconds must be >= 0")
    check(generation.get("write_mode") in VALID_WRITE_MODES, f"generation.write_mode must be one of {sorted(VALID_WRITE_MODES)}")
    for flag in (
        "enable_incremental_generation",
        "enable_parallel_generation",
        "generation_checkpoint_enabled",
    ):
        check(isinstance(generation.get(flag), bool), f"generation.{flag} must be a boolean")

    # ----------------------------------------------------------------------- api
    api = config.get("api", {})
    check(api.get("api_mode") in VALID_API_MODES, f"api.api_mode must be one of {sorted(VALID_API_MODES)} (Free Edition has no internet APIs by default)")
    check(_is_int(api.get("records_per_page")) and api.get("records_per_page", 0) > 0, "api.records_per_page must be a positive integer")
    check(
        api.get("page_size") == api.get("records_per_page"),
        "api.page_size must equal api.records_per_page (page_size mirrors records_per_page for compatibility)",
    )
    check(_is_int(api.get("api_retry_count")) and api.get("api_retry_count", -1) >= 0, "api.api_retry_count must be >= 0")
    check(_is_int(api.get("api_timeout_seconds")) and api.get("api_timeout_seconds", 0) > 0, "api.api_timeout_seconds must be a positive integer")
    check(isinstance(api.get("incremental_extraction_enabled"), bool), "api.incremental_extraction_enabled must be a boolean")

    # ----------------------------------------------------------------------- cdc
    cdc = config.get("cdc", {})
    cdc_weights = cdc.get("operation_weights", {})
    check(isinstance(cdc_weights, dict) and bool(cdc_weights), "cdc.operation_weights must be a non-empty mapping")
    if isinstance(cdc_weights, dict) and cdc_weights:
        total = sum(float(v) for v in cdc_weights.values())
        check(abs(total - 1.0) <= 0.001, f"cdc.operation_weights must sum to 1.0 (got {total:.3f})")
        for op, value in cdc_weights.items():
            check(op in ("I", "U", "D"), f"cdc.operation_weights has invalid operation '{op}' (allowed: I, U, D)")
            check(_is_fraction(value) and value > 0, f"cdc.operation_weights.{op} must be in (0, 1]")
    for flag in (
        "enable_insert_events",
        "enable_update_events",
        "enable_delete_events",
        "enable_out_of_order_events",
        "enable_duplicate_cdc_events",
    ):
        check(isinstance(cdc.get(flag), bool), f"cdc.{flag} must be a boolean")
    check(
        isinstance(cdc.get("cdc_checkpoint_path"), str) and not cdc.get("cdc_checkpoint_path", "").startswith("/"),
        "cdc.cdc_checkpoint_path must be a volume-relative path string",
    )

    # ---------------------------------------------------------------- historical
    historical = config.get("historical", {})
    try:
        start = date.fromisoformat(str(historical.get("historical_start_date")))
        end = date.fromisoformat(str(historical.get("historical_end_date")))
        check(start <= end, "historical.historical_start_date must be <= historical_end_date")
        check((end - start).days >= 364, "historical window must span at least 12 months")
    except (TypeError, ValueError):
        errors.append("historical.historical_start_date/end_date must be ISO dates (YYYY-MM-DD)")
    for flag in (
        "enable_seasonality",
        "enable_weekend_patterns",
        "enable_festive_patterns",
        "enable_late_arriving_records",
    ):
        check(isinstance(historical.get(flag), bool), f"historical.{flag} must be a boolean")

    return len(errors) == 0, errors, warnings


def validate_or_raise(config: Dict[str, Any]) -> None:
    """Validate the configuration; raise ``ValueError`` listing every problem."""
    ok, errors, warnings = validate_config(config)
    for warning in warnings:
        logger.warning("Config warning: %s", warning)
    if not ok:
        raise ValueError(
            "Invalid configuration:\n" + "\n".join(f"  - {error}" for error in errors)
        )
    logger.info("Configuration validated successfully (%d warning(s)).", len(warnings))
