"""Schema management: canonical schema, alias-based drift tolerance, fingerprints.

Compatibility policy
--------------------
* Additive drift  (new, unknown fields)      -> compatible: kept in `extras`, alert raised.
* Rename / nesting / unit change (known alias) -> compatible: mapped to canonical field.
* Breaking drift (required field missing or uncastable) -> record goes to dead-letter queue.

In `strict` compatibility mode (see pipeline.py) additive drift is also rejected.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional

from .errors import SchemaError


# ---------- casting helpers ----------
def to_str(v: Any) -> str:
    s = str(v).strip()
    if not s:
        raise ValueError("empty string")
    return s


def to_float(v: Any) -> float:
    if isinstance(v, bool):
        raise ValueError("bool is not numeric")
    return float(v)


def to_datetime(v: Any) -> datetime:
    """Accepts epoch seconds, epoch millis, or ISO-8601 strings -> aware UTC datetime."""
    if isinstance(v, bool):
        raise ValueError("bool is not a timestamp")
    if isinstance(v, (int, float)) or (isinstance(v, str) and v.replace(".", "", 1).isdigit()):
        n = float(v)
        if n > 1e11:  # milliseconds
            n /= 1000
        return datetime.fromtimestamp(n, tz=timezone.utc)
    dt = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def fahrenheit_to_celsius(v: Any) -> float:
    return (to_float(v) - 32) * 5 / 9


Converter = Optional[Callable[[Any], Any]]


@dataclass(frozen=True)
class FieldSpec:
    name: str
    cast: Callable[[Any], Any]
    required: bool = False
    # (flattened source path, optional converter) in priority order
    aliases: tuple[tuple[str, Converter], ...] = ()


CANONICAL_FIELDS: tuple[FieldSpec, ...] = (
    FieldSpec("device_id", to_str, True,
              (("device_id", None), ("deviceId", None), ("device.id", None), ("id", None))),
    FieldSpec("event_time", to_datetime, True,
              (("ts", None), ("timestamp", None), ("ts_ms", None), ("event_time", None))),
    FieldSpec("temperature_c", to_float, True,
              (("temp_c", None), ("temperature_c", None), ("readings.temp_c", None),
               ("temperature", None), ("temp_f", fahrenheit_to_celsius),
               ("temperature_f", fahrenheit_to_celsius))),
    FieldSpec("humidity_pct", to_float, False,
              (("humidity", None), ("humidity_pct", None), ("readings.humidity", None))),
    FieldSpec("battery_pct", to_float, False,
              (("battery", None), ("battery_pct", None), ("power.battery_level", None))),
    FieldSpec("firmware", to_str, False,
              (("fw", None), ("firmware", None), ("fw_version", None))),
)


def flatten(obj: dict, prefix: str = "") -> dict[str, Any]:
    """Flatten nested dicts into dotted paths: {'a': {'b': 1}} -> {'a.b': 1}."""
    flat: dict[str, Any] = {}
    for key, value in obj.items():
        path = f"{prefix}{key}"
        if isinstance(value, dict):
            flat.update(flatten(value, f"{path}."))
        else:
            flat[path] = value
    return flat


def fingerprint(flat: dict[str, Any]) -> str:
    """Stable id of a payload's structure (field paths + JSON types)."""
    sig = ",".join(f"{k}:{type(v).__name__}" for k, v in sorted(flat.items()))
    return hashlib.sha1(sig.encode()).hexdigest()[:12]


@dataclass
class NormalizedRecord:
    values: dict[str, Any]
    extras: dict[str, Any] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)


def normalize(flat: dict[str, Any]) -> NormalizedRecord:
    """Map a flattened payload onto the canonical schema."""
    values: dict[str, Any] = {}
    consumed: set[str] = set()
    warnings: list[str] = []

    for spec in CANONICAL_FIELDS:
        value = None
        for path, converter in spec.aliases:
            if flat.get(path) is not None:
                consumed.add(path)
                try:
                    value = (converter or spec.cast)(flat[path])
                    break
                except (ValueError, TypeError, OverflowError, OSError):
                    if spec.required:
                        raise SchemaError(f"bad_type:{spec.name}")
                    warnings.append(f"bad_type:{spec.name}")
        if value is None and spec.required:
            raise SchemaError(f"missing_required:{spec.name}")
        values[spec.name] = value

    extras = {k: v for k, v in flat.items() if k not in consumed}
    return NormalizedRecord(values, extras, warnings)
