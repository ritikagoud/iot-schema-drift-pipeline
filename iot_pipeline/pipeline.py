"""Core pipeline: decode -> normalize -> drift detection -> enrich -> validate -> micro-batch sink."""
from __future__ import annotations

import json
import logging
import signal
import time
from datetime import datetime, timezone
from typing import Any, Optional

from .errors import DuplicateRecord, RejectedRecord, SchemaError
from .monitoring import Monitor
from .quality import Deduplicator, validate
from .schema import fingerprint, flatten, normalize
from .sources import Source
from .warehouse import Warehouse

log = logging.getLogger("iot_pipeline")

DEVICE_REGIONS = {"nyc": "us-east", "sfo": "us-west", "ber": "eu-central"}  # enrichment lookup
COMPAT_MODES = ("lenient", "strict")


class Pipeline:
    """
    compat_mode:
      lenient (default) - additive drift is accepted (extras kept) and alerted.
      strict            - any unmapped field is treated as breaking and dead-lettered.
    """

    def __init__(self, warehouse: Warehouse, monitor: Optional[Monitor] = None,
                 batch_size: int = 200, poll_timeout_s: float = 1.0,
                 compat_mode: str = "lenient", max_retries: int = 3, retry_backoff_s: float = 0.5):
        if compat_mode not in COMPAT_MODES:
            raise ValueError(f"compat_mode must be one of {COMPAT_MODES}")
        self.warehouse = warehouse
        self.monitor = monitor or Monitor()
        self.dedup = Deduplicator()
        self.batch_size = batch_size
        self.poll_timeout_s = poll_timeout_s
        self.compat_mode = compat_mode
        self.max_retries = max_retries
        self.retry_backoff_s = retry_backoff_s
        self._versions: dict[str, int] = {}   # fingerprint -> version cache (avoids a DB hit per message)
        self._running = True

    # ---------- per-message ----------
    @staticmethod
    def _decode(raw: bytes) -> dict[str, Any]:
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise SchemaError("invalid_json")
        if not isinstance(payload, dict):
            raise SchemaError("invalid_json")
        return payload

    def _resolve_version(self, flat: dict[str, Any], extras: dict[str, Any]) -> tuple[int, str]:
        fp = fingerprint(flat)
        version = self._versions.get(fp)
        if version is None:
            version, is_new = self.warehouse.register_schema(fp, list(flat))
            self._versions[fp] = version
            if is_new:
                self.monitor.alert("SCHEMA_CHANGE",
                                   f"new payload structure v{version} ({fp}): {sorted(flat)}")
                if extras:
                    self.monitor.alert("UNMAPPED_FIELDS",
                                       f"v{version} has unmapped fields: {sorted(extras)}")
        return version, fp

    def _transform(self, raw: bytes) -> dict[str, Any]:
        """Return a warehouse row, or raise RejectedRecord / DuplicateRecord."""
        flat = flatten(self._decode(raw))
        rec = normalize(flat)                      # breaking drift -> SchemaError
        if self.compat_mode == "strict" and rec.extras:
            raise SchemaError("unexpected_fields")
        for warning in rec.warnings:
            self.monitor.incr(f"warning.{warning}")

        values = rec.values
        validate(values)                           # QualityError
        if self.dedup.is_duplicate((values["device_id"], values["event_time"])):
            raise DuplicateRecord()
        version, fp = self._resolve_version(flat, rec.extras)

        return {
            **values,
            "event_time": values["event_time"].isoformat(),
            "temperature_f": round(values["temperature_c"] * 9 / 5 + 32, 2),                 # derived
            "region": DEVICE_REGIONS.get(values["device_id"].split("-")[0], "unknown"),      # enrichment
            "schema_version": version,
            "schema_fingerprint": fp,
            "extras_json": json.dumps(rec.extras, sort_keys=True) if rec.extras else None,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        }

    # ---------- micro-batch ----------
    def _write_with_retry(self, good: list[dict], dead: list[tuple[str, str]]) -> int:
        for attempt in range(1, self.max_retries + 1):
            try:
                return self.warehouse.write_batch(good, dead)
            except Exception as exc:               # sink outage: back off, then give up loudly
                self.monitor.incr("sink_errors")
                if attempt == self.max_retries:
                    self.monitor.alert("SINK_FAILURE", f"giving up after {attempt} attempts: {exc}")
                    raise                          # offsets stay uncommitted -> batch is redelivered
                delay = self.retry_backoff_s * 2 ** (attempt - 1)
                log.warning("sink write failed (%s); retry %d in %.1fs", exc, attempt, delay)
                time.sleep(delay)
        raise AssertionError("unreachable")

    def process_batch(self, messages: list[bytes]) -> tuple[int, int]:
        started = time.perf_counter()
        good: list[dict] = []
        dead: list[tuple[str, str]] = []
        for raw in messages:
            try:
                good.append(self._transform(raw))
            except DuplicateRecord:
                self.monitor.incr("duplicates")
            except RejectedRecord as exc:          # quarantine; never crash the stream
                dead.append((exc.reason, raw.decode("utf-8", "replace")))
                if (isinstance(exc, SchemaError) and exc.reason != "invalid_json"
                        and f"dlq.{exc.reason}" not in self.monitor.metrics):
                    self.monitor.alert("BREAKING_SCHEMA", f"first occurrence of {exc.reason}")
                self.monitor.incr(f"dlq.{exc.reason}")

        inserted = self._write_with_retry(good, dead)
        self.monitor.incr("batches")
        self.monitor.incr("ingested", inserted)
        self.monitor.incr("dead_lettered", len(dead))
        self.monitor.check_batch(len(messages), len(dead))
        log.info("batch: in=%d ingested=%d dead=%d %.0fms", len(messages), inserted, len(dead),
                 (time.perf_counter() - started) * 1000)
        return inserted, len(dead)

    def stop(self) -> None:
        self._running = False

    def run(self, source: Source) -> None:
        signal.signal(signal.SIGINT, lambda *_: self.stop())
        signal.signal(signal.SIGTERM, lambda *_: self.stop())
        try:
            while self._running:
                messages = source.poll(self.batch_size, self.poll_timeout_s)
                if not messages:
                    if source.finite:
                        break
                    continue
                self.process_batch(messages)
                source.commit()                    # only after the sink succeeded -> at-least-once
        finally:
            source.close()
            log.info("final metrics: %s", dict(self.monitor.metrics))
