"""Deterministic coverage planner for UTC epoch-ms and block-height ranges.

Both boundaries use half-open intervals [start, end). Callers must use ONE
consistent unit per call (e.g. integer UTC milliseconds or integer block height).
No database or network calls take place here.
"""
from __future__ import annotations

from collections.abc import Iterable


def missing_ranges(
    start: int,
    end: int,
    verified_coverage: Iterable[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Find uncovered ranges after merging overlapping or adjoining coverage.

    Coverage must come from *persisted and quality-verified* records; never pass
    requested API windows or incomplete run states.
    """
    if (isinstance(start, bool) or isinstance(end, bool)
            or not isinstance(start, int) or not isinstance(end, int)):
        raise TypeError("start and end must be integer range coordinates")
    if start < 0 or end < 0 or start > end:
        raise ValueError("expected 0 <= start <= end")

    intervals: list[tuple[int, int]] = []
    for left, right in verified_coverage:
        if (isinstance(left, bool) or isinstance(right, bool)
                or not isinstance(left, int) or not isinstance(right, int)):
            raise TypeError("coverage boundaries must be integers")
        if left < 0 or right <= left:
            raise ValueError(f"invalid verified-coverage interval: {(left, right)}")
        if right > start and left < end:
            intervals.append((max(start, left), min(end, right)))

    if start == end:
        return []

    gaps: list[tuple[int, int]] = []
    cursor = start
    for left, right in sorted(intervals):
        if right <= cursor:
            continue
        if left > cursor:
            gaps.append((cursor, left))
        cursor = max(cursor, right)
        if cursor >= end:
            break
    if cursor < end:
        gaps.append((cursor, end))
    return gaps
