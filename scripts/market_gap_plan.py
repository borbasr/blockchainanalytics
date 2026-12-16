"""Plan bounded, minute-aligned, read-only backfill windows from verified M3 coverage.

Do not use API-request windows as coverage: only persisted and quality-verified
ranges from ingestion.coverage are eligible. All coordinates are UTC epoch ms.
This planner does not connect to databases, fetch data, or enable writes.
"""
from __future__ import annotations

from collections.abc import Iterable

from scripts.ingestion_ranges import missing_ranges

MINUTE_MS = 60_000
DEFAULT_MAX_MINUTES = 1000


def plan_missing_minutes(
    start_ms: int,
    end_ms: int,
    verified_coverage: Iterable[tuple[int, int]],
    *,
    max_minutes: int = DEFAULT_MAX_MINUTES,
) -> list[tuple[int, int]]:
    """Return API-sized, half-open ranges [start_ms, end_ms)."""
    if isinstance(start_ms, bool) or isinstance(end_ms, bool):
        raise TypeError("timestamps must be integer UTC milliseconds")
    if not isinstance(start_ms, int) or not isinstance(end_ms, int):
        raise TypeError("timestamps must be integer UTC milliseconds")
    if start_ms < 0 or end_ms <= start_ms:
        raise ValueError("expected 0 <= start_ms < end_ms")
    if start_ms % MINUTE_MS or end_ms % MINUTE_MS:
        raise ValueError("timestamps must be aligned to a UTC minute")
    if isinstance(max_minutes, bool) or not isinstance(max_minutes, int):
        raise TypeError("max_minutes must be an integer")
    if max_minutes < 1:
        raise ValueError("max_minutes must be >= 1")

    source = list(verified_coverage)
    for left, right in source:
        if left % MINUTE_MS or right % MINUTE_MS:
            raise ValueError("coverage timestamps must align to full minutes")

    windows: list[tuple[int, int]] = []
    limit = max_minutes * MINUTE_MS
    for gap_start, gap_end in missing_ranges(start_ms, end_ms, source):
        cursor = gap_start
        while cursor < gap_end:
            next_end = min(cursor + limit, gap_end)
            windows.append((cursor, next_end))
            cursor = next_end
    return windows
