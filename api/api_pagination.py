"""Pagination utilities for API extraction."""
from __future__ import annotations

import math
from typing import Any, Callable, Dict, Iterator, Optional


def page_count(total_records: int, page_size: int) -> int:
    """Number of pages needed for ``total_records`` at ``page_size``."""
    return math.ceil(total_records / page_size) if total_records > 0 else 0


def iter_api_pages(
    fetch_page: Callable[..., Dict[str, Any]],
    page_size: int,
    updated_since: Optional[str] = None,
    max_pages: Optional[int] = None,
    start_page: int = 1,
) -> Iterator[Dict[str, Any]]:
    """Yield each page response until the API reports the end.

    ``fetch_page(page, page_size, updated_since)`` must return the mock
    response dict. Stops on: NO_CONTENT status, empty records, page beyond
    total_pages, records seen reaching total_records, or ``max_pages``.
    total_pages is re-read from every response, so APIs whose data grows
    mid-pagination are followed correctly.
    """
    page = start_page
    seen = 0
    while True:
        response = fetch_page(page, page_size, updated_since)
        if response.get("status") != "OK" or not response.get("records"):
            return
        yield response
        seen += len(response["records"])
        page += 1
        if max_pages is not None and page - start_page >= max_pages:
            return
        total_pages = response.get("total_pages", 0)
        if total_pages and page > total_pages:
            return
        total_records = response.get("total_records", 0)
        if total_records and seen >= total_records:
            return