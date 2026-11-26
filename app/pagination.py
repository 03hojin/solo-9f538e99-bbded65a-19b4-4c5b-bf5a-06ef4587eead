"""Server-side paged results for large report batches.

When a batch opts into paging, every query result is snapshotted *inside
PostgreSQL* with ``CREATE TABLE ... AS EXECUTE <prepared statement>`` while the
batch runs, so detail rows never cross into the application at receipt time
(the receipt only carries per-query row counts). Clients then collect the
detail page by page.

The application keeps only:

* :class:`PaginationRegistry` — tiny per-query metadata (table name, row
  count, page count, columns, ORDER BY clause). No row payloads.
* :class:`PageCache` — a bounded LRU of already-read pages so a recently read
  page can be re-served even when both connections are busy. Its capacity is a
  fixed number of pages, therefore the buffered body never grows with the
  total result rows of a batch.

Snapshot tables are regular tables (visible to both connections). They are
dropped when the batch receipt is evicted from the in-memory history, and any
leftovers are swept at startup.
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

# Hard requirement: one page never holds more than this many detail rows.
MAX_PAGE_ROWS = 200

# Snapshot table name prefix (kept short: batch_id is 12 hex chars + index).
SNAPSHOT_PREFIX = "rps_"


def snapshot_table_name(batch_id: str, query_index: int) -> str:
    return f"{SNAPSHOT_PREFIX}{batch_id}_{query_index}"


class PaginationError(RuntimeError):
    code = "pagination_error"


class PaginationNotAvailable(PaginationError):
    """Batch unknown, not paged, or its paging data already cleaned up."""

    code = "pagination_not_available"


class PageOutOfRange(PaginationError):
    code = "page_out_of_range"


class ConnectionsBusy(PaginationError):
    """Both connections are busy and the page is not in the read cache."""

    code = "connections_busy"


@dataclass(frozen=True)
class PagedQuery:
    """Metadata for one paged query result (never the rows themselves)."""

    query_index: int
    table: str
    row_count: int
    page_count: int
    page_size: int
    columns: tuple[str, ...]
    order_by: str
    template: str | None


@dataclass
class PagedBatch:
    batch_id: str
    page_size: int
    created_at: str
    queries: dict[int, PagedQuery]

    def tables(self) -> list[str]:
        return [q.table for q in self.queries.values()]


class PaginationRegistry:
    """batch_id -> PagedBatch. Tiny metadata only; thread-safe."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._batches: dict[str, PagedBatch] = {}

    def register(self, entry: PagedBatch) -> None:
        with self._lock:
            self._batches[entry.batch_id] = entry

    def get(self, batch_id: str) -> PagedBatch | None:
        with self._lock:
            return self._batches.get(batch_id)

    def pop(self, batch_id: str) -> PagedBatch | None:
        with self._lock:
            return self._batches.pop(batch_id, None)

    def clear(self) -> None:
        with self._lock:
            self._batches.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._batches)


class PageCache:
    """Bounded LRU of already-read pages.

    Lets clients re-read a recently fetched page even when both PostgreSQL
    connections are busy. Capacity is a fixed number of *pages*, so the
    buffered body is O(max_pages * page_size) and never grows with the total
    result rows of a batch.
    """

    def __init__(self, max_pages: int = 16) -> None:
        self._lock = threading.RLock()
        self._max = max(1, int(max_pages))
        self._pages: "OrderedDict[tuple[str, int, int], dict[str, Any]]" = OrderedDict()

    def get(self, batch_id: str, query_index: int, page: int) -> dict[str, Any] | None:
        with self._lock:
            key = (batch_id, query_index, page)
            payload = self._pages.get(key)
            if payload is not None:
                self._pages.move_to_end(key)
            return payload

    def put(self, batch_id: str, query_index: int, page: int, payload: dict[str, Any]) -> None:
        with self._lock:
            key = (batch_id, query_index, page)
            self._pages[key] = payload
            self._pages.move_to_end(key)
            while len(self._pages) > self._max:
                self._pages.popitem(last=False)

    def purge_batch(self, batch_id: str) -> int:
        with self._lock:
            doomed = [k for k in self._pages if k[0] == batch_id]
            for key in doomed:
                self._pages.pop(key, None)
            return len(doomed)

    def clear(self) -> None:
        with self._lock:
            self._pages.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._pages)
