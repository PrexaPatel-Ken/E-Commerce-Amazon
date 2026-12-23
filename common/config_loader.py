"""Centralized configuration loader for the E-Commerce Data Generation Platform.

Every notebook and module loads the SAME config/config.yaml file via this module.
PyYAML is the primary parser (available on Databricks serverless runtimes); a JSON
fallback (config/config.json) or an explicit dict override is supported when the
YAML dependency is unavailable.

Configuration contains no credentials or secrets by design; the display helper
prints only operational settings.
"""
from __future__ import annotations

import copy
import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

try:
    import yaml  # PyYAML is preinstalled on Databricks serverless Python runtimes

    _YAML_AVAILABLE = True
except ImportError:  # pragma: no cover - defensive fallback
    _YAML_AVAILABLE = False

# Project layout: <root>/common/config_loader.py  ->  project root is two levels up.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"
JSON_FALLBACK_PATH = PROJECT_ROOT / "config" / "config.json"


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge ``override`` into ``base`` (override values win)."""
    merged = copy.deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _read_config_file(path: Path) -> Dict[str, Any]:
    """Read a configuration file, honouring YAML -> JSON fallback rules."""
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    text = path.read_text()
    if path.suffix in (".yaml", ".yml"):
        if _YAML_AVAILABLE:
            parsed = yaml.safe_load(text)
            if not isinstance(parsed, dict):
                raise ValueError(f"Config file {path} did not parse to a mapping")
            return parsed
        logger.warning("PyYAML unavailable; attempting JSON fallback config.")
        if JSON_FALLBACK_PATH.exists():
            return json.loads(JSON_FALLBACK_PATH.read_text())
        raise RuntimeError(
            "PyYAML is unavailable and no JSON fallback config exists at %s",
            JSON_FALLBACK_PATH,
        )
    if path.suffix == ".json":
        return json.loads(text or "{}")
    # Unknown extension: try YAML first, then JSON.
    if _YAML_AVAILABLE:
        try:
            return yaml.safe_load(text) or {}
        except Exception:  # noqa: BLE001 - fall through to JSON
            pass
    return json.loads(text)


def load_config(
    config_path: Optional[str] = None,
    overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Load the centralized configuration.

    Args:
        config_path: optional explicit config file path. Notebooks should avoid
            this and rely on the default central file; use only when documented.
        overrides: optional partial config dict merged on top of the loaded file
            (documented, explicit notebook override mechanism), e.g.
            ``{"execution_profiles": {"selected_profile": "small"}}``.

    Returns:
        The effective configuration dictionary.
    """
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    config = _read_config_file(path)
    if overrides:
        config = _deep_merge(config, overrides)
        logger.info("Applied explicit config overrides for sections: %s", sorted(overrides))
    logger.info("Configuration loaded from %s", path)
    return config


def get_effective_volumes(config: Dict[str, Any]) -> Dict[str, int]:
    """Apply the selected execution profile to ``dataset_volumes``.

    Streaming volume is intentionally NOT part of ``dataset_volumes`` and is
    therefore never scaled or capped by execution profiles.
    """
    profiles = config.get("execution_profiles", {})
    selected = profiles.get("selected_profile")
    multipliers = profiles.get("profiles", {})
    if selected not in multipliers:
        raise ValueError(
            f"Unknown execution profile '{selected}'. Available: {sorted(multipliers)}"
        )
    factor = float(multipliers[selected])
    if not 0.0 < factor <= 1.0:
        raise ValueError(f"Profile '{selected}' multiplier must be in (0, 1]; got {factor}")
    volumes = config.get("dataset_volumes", {})
    effective = {
        name: max(1, int(round(int(count) * factor)))
        for name, count in volumes.items()
    }
    logger.info("Effective volumes (profile=%s, x%.2f): %s", selected, factor, effective)
    return effective


def get_section(config: Dict[str, Any], name: str) -> Dict[str, Any]:
    """Return a configuration section, raising a clear error if missing."""
    section = config.get(name)
    if not isinstance(section, dict):
        raise KeyError(f"Configuration section '{name}' is missing or invalid")
    return section


def display_effective_config(config: Dict[str, Any]) -> str:
    """Render a human-readable summary of the effective configuration.

    Prints only operational settings - configuration stores and never displays
    credentials or secrets.
    """
    project = config.get("project", {})
    profiles = config.get("execution_profiles", {})
    selected = profiles.get("selected_profile", "n/a")
    factor = profiles.get("profiles", {}).get(selected, "n/a")
    streaming = config.get("streaming", {})
    unlimited = streaming.get("enable_unlimited_streaming")
    storage = config.get("storage", {})
    discrepancies = config.get("discrepancies", {})
    volumes = get_effective_volumes(config)
    lines = [
        "=" * 72,
        f"Project      : {project.get('project_name')} v{project.get('project_version')} "
        f"[{project.get('environment')}]",
        f"Seed/Timezone: {project.get('random_seed')} / {project.get('timezone')} "
        f"| Log level: {project.get('logging_level')}",
        f"Profile      : {selected} (x{factor}) -> finite volumes scaled accordingly",
        f"Streaming    : {'UNLIMITED until manual stop' if unlimited else 'finite mode'} | "
        f"{streaming.get('events_per_micro_batch')} events/micro-batch every "
        f"{streaming.get('generation_interval_seconds')}s | consumer trigger "
        f"{streaming.get('consumer_trigger_interval_seconds')}s",
        f"Storage      : {storage.get('catalog_name')}.{storage.get('schema_name')} "
        f"(Delta managed, prefix '{storage.get('source_table_prefix')}') "
        f"| audit schema: {storage.get('audit_schema')}",
        f"Discrepancies: {'ENABLED' if project.get('enable_data_discrepancies') else 'disabled'} "
        + ", ".join(
            f"{k}={'on' if v.get('enabled') else 'off'}@{v.get('rate')}"
            for k, v in discrepancies.items()
        ),
        "-" * 72,
        "Effective finite dataset volumes (after profile scaling):",
    ]
    lines.extend(f"  {name:<18} {count:>10,}" for name, count in volumes.items())
    lines.append(f"  {'TOTAL':<18} {sum(volumes.values()):>10,}")
    lines.append("=" * 72)
    return "\n".join(lines)
