"""Streaming data-quality checks: range rules, clock skew, bounded de-duplication."""
from __future__ import annotations

from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from .errors import QualityError

RANGES = {
    "temperature_c": (-60.0, 150.0),
    "humidity_pct": (0.0, 100.0),
    "battery_pct": (0.0, 100.0),
}
MAX_FUTURE_SKEW = timedelta(minutes=5)


def validate(values: dict[str, Any], now: Optional[datetime] = None) -> None:
    """Raise QualityError if the record violates a rule."""
    now = now or datetime.now(timezone.utc)
    for name, (lo, hi) in RANGES.items():
        v = values.get(name)
        if v is not None and not lo <= v <= hi:
            raise QualityError(f"out_of_range:{name}")
    if values["event_time"] > now + MAX_FUTURE_SKEW:
        raise QualityError("future_timestamp")


class Deduplicator:
    """Remembers the last `capacity` keys (LRU) to drop redelivered messages."""

    def __init__(self, capacity: int = 100_000):
        self._seen: OrderedDict[tuple, None] = OrderedDict()
        self._capacity = capacity

    def is_duplicate(self, key: tuple) -> bool:
        if key in self._seen:
            self._seen.move_to_end(key)
            return True
        self._seen[key] = None
        if len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        return False
