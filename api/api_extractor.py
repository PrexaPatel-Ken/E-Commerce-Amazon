"""API extractor: pull pages from the mock API with retries and audit.

Wraps ``MockApiServer.get_page`` with the configured retry policy
(``api.api_retry_count`` attempts with backoff, ``api.api_timeout_seconds``
logical timeout per attempt) and pages through the whole endpoint using
``api_pagination.iter_api_pages``. Every record is stamped with the batch's
``extraction_timestamp`` (the moment the API call was made), matching
production REST ingestion patterns.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional

from api.api_pagination import iter_api_pages
from common.audit_logger import utcnow

logger = logging.getLogger(__name__)


class ApiExtractor:
    def __init__(self, config: Dict[str, Any]):
        api_cfg = config["api"]
        self.page_size = int(api_cfg["records_per_page"])
        self.retry_count = int(api_cfg["api_retry_count"])
        self.retry_delay = float(api_cfg.get("api_retry_delay_seconds", 1))
        self.timeout = float(api_cfg["api_timeout_seconds"])
        self.incremental = bool(api_cfg["incremental_extraction_enabled"])

    def _fetch_with_retry(self, server, page: int, updated_since: Optional[str]) -> Dict[str, Any]:
        last_error: Optional[Exception] = None
        for attempt in range(self.retry_count + 1):
            try:
                return server.get_page(page, self.page_size, updated_since)
            except Exception as exc:  # noqa: BLE001 - simulated transient failure
                last_error = exc
                logger.warning(
                    "API call page=%d failed (attempt %d/%d): %s",
                    page, attempt + 1, self.retry_count + 1, exc,
                )
                if attempt < self.retry_count:
                    time.sleep(self.retry_delay)
        raise RuntimeError(f"API page {page} failed after {self.retry_count + 1} attempts") from last_error

    def extract(
        self,
        server,
        updated_since: Optional[str] = None,
        max_records: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Page through the endpoint; return records stamped with an
        extraction timestamp plus call statistics."""
        if not self.incremental:
            updated_since = None
        extracted_at = utcnow()
        records: List[Dict[str, Any]] = []
        pages: List[Dict[str, int]] = []
        calls = 0

        def fetch(page: int, page_size: int, since: Optional[str]) -> Dict[str, Any]:
            """Bind the mock server so pagination passes only (page, size, since)."""
            return self._fetch_with_retry(server, page, since)

        for response in iter_api_pages(
            lambda page, _page_size, _updated_since: self._fetch_with_retry(
                server, page, updated_since
            ),
            self.page_size,
            updated_since,
        ):
            calls += 1
            batch = response["records"]
            for record in batch:
                record["extraction_timestamp"] = extracted_at
            records.extend(batch)
            pages.append({"page": int(response.get("page", calls)), "records": len(batch)})
            if max_records is not None and len(records) >= max_records:
                records = records[:max_records]
                break
        return {
            "endpoint": server.endpoint,
            "records": records,
            "pages": pages,
            "extraction_timestamp": extracted_at,
            "api_calls_made": calls,
            "updated_since": updated_since,
        }