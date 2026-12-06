"""Generates IoT payloads across three firmware schema generations plus bad data."""
from __future__ import annotations

import json
import random
import time


def generate(n: int, seed: int = 7, start_ts: float | None = None):
    rng = random.Random(seed)
    base = start_ts or time.time() - n
    sites = ["nyc", "sfo", "ber"]
    for i in range(n):
        dev, ts = f"{rng.choice(sites)}-{rng.randint(1, 5):03d}", int(base + i)
        t, h = round(rng.uniform(15, 30), 1), round(rng.uniform(30, 70), 1)
        # firmware rollout: v1 -> v2 (renames, ISO time, Fahrenheit) -> v3 (nested, new fields)
        phase = 0 if i < n * 0.4 else 1 if i < n * 0.7 else 2
        if phase == 0:
            msg = {"device_id": dev, "ts": ts, "temp_c": t, "humidity": h}
        elif phase == 1:
            iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))
            msg = {"deviceId": dev, "timestamp": iso, "temp_f": round(t * 9 / 5 + 32, 1),
                   "humidity": str(h), "battery": rng.randint(20, 100)}
        else:
            msg = {"device": {"id": dev}, "ts_ms": ts * 1000,
                   "readings": {"temp_c": t, "humidity": h}, "fw": "3.1.0",
                   "power": {"battery_level": rng.randint(20, 100)},
                   "rssi": rng.randint(-90, -40)}  # unknown new field
        roll = rng.random()
        if roll < 0.02:
            yield b"{not json"
        elif roll < 0.04:
            msg.pop("temp_c", None); msg.pop("temp_f", None); msg.pop("readings", None)
            yield json.dumps(msg).encode()          # breaking: required field gone
        elif roll < 0.06 and phase == 0:
            msg["temp_c"] = 999                      # out of range
            yield json.dumps(msg).encode()
        else:
            yield json.dumps(msg).encode()
            if roll > 0.98:
                yield json.dumps(msg).encode()      # redelivered duplicate
