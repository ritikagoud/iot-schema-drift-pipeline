"""Message sources. A source returns raw bytes and commits offsets only after the sink succeeds."""
from __future__ import annotations

from typing import Iterable, Protocol


class Source(Protocol):
    finite: bool
    def poll(self, max_records: int, timeout_s: float) -> list[bytes]: ...
    def commit(self) -> None: ...
    def close(self) -> None: ...


class KafkaSource:
    """At-least-once Kafka consumer (pip install kafka-python)."""
    finite = False

    def __init__(self, topic: str, bootstrap: str, group_id: str = "iot-ingest"):
        from kafka import KafkaConsumer  # lazy import: only needed for real Kafka
        self._consumer = KafkaConsumer(
            topic, bootstrap_servers=bootstrap, group_id=group_id,
            enable_auto_commit=False, auto_offset_reset="earliest")

    def poll(self, max_records: int, timeout_s: float) -> list[bytes]:
        batches = self._consumer.poll(timeout_ms=int(timeout_s * 1000), max_records=max_records)
        return [m.value for msgs in batches.values() for m in msgs]

    def commit(self) -> None:
        self._consumer.commit()

    def close(self) -> None:
        self._consumer.close()


class IterableSource:
    """In-memory source for demos and tests; finite, so the run loop terminates."""
    finite = True

    def __init__(self, messages: Iterable[bytes]):
        self._it = iter(messages)
        self.commits = 0

    def poll(self, max_records: int, timeout_s: float) -> list[bytes]:
        out = []
        for _ in range(max_records):
            try:
                out.append(next(self._it))
            except StopIteration:
                break
        return out

    def commit(self) -> None:
        self.commits += 1

    def close(self) -> None:
        pass
