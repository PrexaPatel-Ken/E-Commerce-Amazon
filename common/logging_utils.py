"""Logging utilities for the E-Commerce Data Generation Platform.

Configures a single stdout stream handler on the root logger with a
consistent format; the log level is driven by ``project.logging_level`` in the
central config.yaml (never hardcoded here).
"""
from __future__ import annotations

import logging
import sys
from typing import Any, Dict, Optional

_CONFIGURED = False


def setup_logging(config: Optional[Dict[str, Any]] = None) -> logging.Logger:
    """Initialize (once) or update the root logger from the central configuration."""
    global _CONFIGURED
    level_name = "INFO"
    if isinstance(config, dict):
        level_name = str(config.get("project", {}).get("logging_level", "INFO")).upper()
    level = getattr(logging, level_name, logging.INFO)
    root = logging.getLogger()
    if not _CONFIGURED:
        handler = logging.StreamHandler(sys.stdout)  # notebook-friendly output
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
                "%Y-%m-%d %H:%M:%S",
            )
        )
        root.addHandler(handler)
        _CONFIGURED = True
    root.setLevel(level)
    # Quiet down noisy third-party loggers
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("py4j.clientserver").setLevel(logging.WARNING)
    return root


def get_logger(name: str) -> logging.Logger:
    """Return a named logger honouring the centrally configured level."""
    return logging.getLogger(name)
