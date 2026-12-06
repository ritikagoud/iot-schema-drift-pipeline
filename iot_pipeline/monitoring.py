"""Metrics and alerting for schema drift and data-quality failures."""
from __future__ import annotations

import logging
from collections import Counter
from typing import Callable

log = logging.getLogger("iot_pipeline")


class Monitor:
    def __init__(self, dlq_rate_threshold: float = 0.05, min_batch_for_rate: int = 20):
        self.metrics: Counter[str] = Counter()
        self.alerts: list[tuple[str, str]] = []
        self.handlers: list[Callable[[str, str], None]] = []  # plug in Slack/PagerDuty here
        self.dlq_rate_threshold = dlq_rate_threshold
        self.min_batch_for_rate = min_batch_for_rate

    def incr(self, name: str, n: int = 1) -> None:
        self.metrics[name] += n

    def alert(self, kind: str, message: str) -> None:
        self.alerts.append((kind, message))
        log.warning("ALERT [%s] %s", kind, message)
        for handler in self.handlers:
            handler(kind, message)

    def check_batch(self, total: int, failed: int) -> None:
        if total >= self.min_batch_for_rate and failed / total > self.dlq_rate_threshold:
            self.alert("HIGH_DLQ_RATE",
                       f"{failed}/{total} records failed ({failed / total:.0%}) in last batch")
