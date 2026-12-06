"""SQLite stand-in for a warehouse: micro-batch sink, dead-letter table, schema registry.

Swap `Warehouse` for a Snowflake/BigQuery/Delta writer by keeping the same three methods.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone

DDL = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    device_id TEXT NOT NULL, event_time TEXT NOT NULL,
    temperature_c REAL NOT NULL, temperature_f REAL NOT NULL,
    humidity_pct REAL, battery_pct REAL, firmware TEXT, region TEXT,
    schema_version INTEGER, schema_fingerprint TEXT, extras_json TEXT, ingested_at TEXT,
    PRIMARY KEY (device_id, event_time)          -- makes replays idempotent
);
CREATE TABLE IF NOT EXISTS dead_letter (
    id INTEGER PRIMARY KEY AUTOINCREMENT, received_at TEXT, reason TEXT, payload TEXT
);
CREATE TABLE IF NOT EXISTS schema_registry (
    fingerprint TEXT PRIMARY KEY, version INTEGER, first_seen TEXT, fields_json TEXT
);
"""
COLUMNS = ("device_id", "event_time", "temperature_c", "temperature_f", "humidity_pct",
           "battery_pct", "firmware", "region", "schema_version", "schema_fingerprint",
           "extras_json", "ingested_at")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Warehouse:
    def __init__(self, path: str = "warehouse.db"):
        self.conn = sqlite3.connect(path)
        self.conn.executescript(DDL)

    def register_schema(self, fp: str, fields: list[str]) -> tuple[int, bool]:
        """Return (version, is_new). New structures get the next version number."""
        row = self.conn.execute(
            "SELECT version FROM schema_registry WHERE fingerprint=?", (fp,)).fetchone()
        if row:
            return row[0], False
        version = self.conn.execute(
            "SELECT COALESCE(MAX(version), 0) + 1 FROM schema_registry").fetchone()[0]
        with self.conn:
            self.conn.execute("INSERT INTO schema_registry VALUES (?,?,?,?)",
                              (fp, version, _now(), json.dumps(sorted(fields))))
        return version, True

    def write_batch(self, records: list[dict], dead: list[tuple[str, str]]) -> int:
        """Atomically persist good rows and dead letters. Returns rows actually inserted."""
        before = self.conn.total_changes
        with self.conn:
            self.conn.executemany(
                f"INSERT OR IGNORE INTO sensor_readings ({','.join(COLUMNS)}) "
                f"VALUES ({','.join('?' * len(COLUMNS))})",
                [tuple(r[c] for c in COLUMNS) for r in records])
            self.conn.executemany(
                "INSERT INTO dead_letter (received_at, reason, payload) VALUES (?,?,?)",
                [(_now(), reason, payload) for reason, payload in dead])
        return self.conn.total_changes - before - len(dead)
