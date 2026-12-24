"""Offline mock HTTP API server (in-process, no network).

SIMULATION HONESTY: a production pipeline would call a REST endpoint over
HTTPS with authentication, rate limits, and transient failures. This mock
runs entirely in-process: it serves paginated JSON-style dict responses
from a JSONL backing file stored in the UC volume, with small simulated
latency. NO web server is started (Databricks Free Edition has no inbound
network) and no data leaves the workspace.
"""
from __future__ import annotations

import json
import logging
import math
import os
import time
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class MockApiServer:
    """A single-endpoint, paginated mock API backed by a JSONL file.

    Response shape (dict, JSON-like):
    ``{"status": "OK", "page": n, "total_pages": m, "total_records": t,
       "records": [...]}``
    Supports incremental filtering via ``updated_since`` (ISO string),
    mirroring typical REST APIs that expose an ``updated_at`` query param.
    """

    def __init__(self, endpoint: str, records: List[Dict[str, Any]], config: Dict[str, Any]):
        self.endpoint = endpoint
        self.records = records
        self.config = config
        self._latency_seconds = 0.02  # simulated network round-trip
        self.calls_served = 0

    # ----------------------------------------------------------- persistence
    @classmethod
    def from_file(cls, endpoint: str, path: str, config: Dict[str, Any]) -> "MockApiServer":
        records: List[Dict[str, Any]] = []
        if os.path.exists(path):
            with open(path, encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        records.append(json.loads(line))
        else:
            # A missing backing store yields an EMPTY server. That is valid
            # for a genuinely fresh store, but it silently masked a missing
            # mock volume during the Dec 23 UAT incident, so warn loudly.
            logger.warning(
                "Mock API '%s': backing store %s does not exist; starting EMPTY",
                endpoint, path,
            )
        server = cls(endpoint, records, config)
        logger.info("Mock API '%s' loaded %d records from %s", endpoint, len(records), path)
        return server

    def save(self, path: str) -> None:
        """Atomically persist the backing store as JSONL."""
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            for record in self.records:
                handle.write(json.dumps(record, default=str) + "\n")
        os.replace(tmp, path)
        logger.info("Mock API '%s': %d records persisted to %s", self.endpoint, len(self.records), path)

    # ---------------------------------------------------- simulated HTTP GET
    def get_page(
        self,
        page_number: int,
        page_size: Optional[int] = None,
        updated_since: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return one page of records (simulates GET /<endpoint>?page=n)."""
        time.sleep(self._latency_seconds)
        self.calls_served += 1
        page_size = int(page_size or self.config["api"]["records_per_page"])
        filtered = self.records
        if updated_since:
            filtered = [r for r in self.records if str(r.get("updated_at", "")) > updated_since]
        total_records = len(filtered)
        total_pages = math.ceil(total_records / page_size) if total_records else 0
        if page_number < 1 or total_records == 0 or page_number > total_pages:
            return {
                "status": "NO_CONTENT",
                "page": page_number,
                "total_pages": total_pages,
                "total_records": total_records,
                "records": [],
            }
        start = (page_number - 1) * page_size
        return {
            "status": "OK",
            "page": page_number,
            "total_pages": total_pages,
            "total_records": total_records,
            "records": filtered[start : start + page_size],
        }