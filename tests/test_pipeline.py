import json
import unittest
from datetime import datetime, timedelta, timezone

from iot_pipeline.errors import QualityError, SchemaError
from iot_pipeline.monitoring import Monitor
from iot_pipeline.pipeline import Pipeline
from iot_pipeline.quality import Deduplicator, validate
from iot_pipeline.schema import flatten, normalize
from iot_pipeline.simulator import generate
from iot_pipeline.sources import IterableSource
from iot_pipeline.warehouse import Warehouse

NOW = int(datetime.now(timezone.utc).timestamp()) - 60


def enc(d):
    return json.dumps(d).encode()


class NormalizeTests(unittest.TestCase):
    def test_v1_v2_v3_map_to_same_canonical_values(self):
        iso = datetime.fromtimestamp(NOW, timezone.utc).isoformat()
        v1 = {"device_id": "nyc-1", "ts": NOW, "temp_c": 20.0, "humidity": 50}
        v2 = {"deviceId": "nyc-1", "timestamp": iso, "temp_f": 68.0, "humidity": "50"}
        v3 = {"device": {"id": "nyc-1"}, "ts_ms": NOW * 1000, "readings": {"temp_c": 20.0, "humidity": 50}}
        results = [normalize(flatten(m)).values for m in (v1, v2, v3)]
        for r in results:
            self.assertEqual(r["device_id"], "nyc-1")
            self.assertAlmostEqual(r["temperature_c"], 20.0)
            self.assertEqual(r["event_time"], results[0]["event_time"])

    def test_unknown_fields_go_to_extras(self):
        rec = normalize(flatten({"device_id": "a", "ts": NOW, "temp_c": 1, "rssi": -70}))
        self.assertEqual(rec.extras, {"rssi": -70})

    def test_missing_required_is_breaking(self):
        with self.assertRaises(SchemaError) as ctx:
            normalize(flatten({"device_id": "a", "ts": NOW}))
        self.assertEqual(ctx.exception.reason, "missing_required:temperature_c")

    def test_uncastable_required_is_breaking(self):
        with self.assertRaises(SchemaError):
            normalize(flatten({"device_id": "a", "ts": NOW, "temp_c": "hot"}))

    def test_bad_optional_type_is_soft(self):
        rec = normalize(flatten({"device_id": "a", "ts": NOW, "temp_c": 1, "humidity": "n/a"}))
        self.assertIsNone(rec.values["humidity_pct"])
        self.assertIn("bad_type:humidity_pct", rec.warnings)


class QualityTests(unittest.TestCase):
    base = {"event_time": datetime.now(timezone.utc), "temperature_c": 20.0,
            "humidity_pct": 50.0, "battery_pct": 80.0}

    def test_valid_record_passes(self):
        validate(self.base)

    def test_out_of_range(self):
        with self.assertRaises(QualityError):
            validate({**self.base, "humidity_pct": 140.0})

    def test_future_timestamp(self):
        with self.assertRaises(QualityError):
            validate({**self.base, "event_time": datetime.now(timezone.utc) + timedelta(hours=1)})

    def test_dedup_lru_eviction(self):
        d = Deduplicator(capacity=2)
        self.assertFalse(d.is_duplicate(("a",)))
        self.assertTrue(d.is_duplicate(("a",)))
        d.is_duplicate(("b",)); d.is_duplicate(("c",))   # evicts "a"
        self.assertFalse(d.is_duplicate(("a",)))


class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.wh = Warehouse(":memory:")
        self.p = Pipeline(self.wh, Monitor(), retry_backoff_s=0)

    def count(self, table):
        return self.wh.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    def test_schema_change_alert_and_registry(self):
        self.p.process_batch([enc({"device_id": "a", "ts": NOW, "temp_c": 1}),
                              enc({"device_id": "a", "ts": NOW + 1, "temp_c": 1, "fw": "2"})])
        self.assertEqual(self.count("schema_registry"), 2)
        self.assertEqual(sum(k == "SCHEMA_CHANGE" for k, _ in self.p.monitor.alerts), 2)

    def test_registry_is_cached_per_fingerprint(self):
        calls = []
        original = self.wh.register_schema
        self.wh.register_schema = lambda *a: calls.append(a) or original(*a)
        self.p.process_batch([enc({"device_id": "a", "ts": NOW + i, "temp_c": 1}) for i in range(50)])
        self.assertEqual(len(calls), 1)

    def test_bad_records_are_quarantined_not_fatal(self):
        ins, dead = self.p.process_batch([
            b"{oops", enc({"device_id": "a", "ts": NOW}),
            enc({"device_id": "a", "ts": NOW, "temp_c": 999}),
            enc({"device_id": "a", "ts": NOW, "temp_c": 20})])
        self.assertEqual((ins, dead), (1, 3))
        reasons = {r[0] for r in self.wh.conn.execute("SELECT reason FROM dead_letter")}
        self.assertEqual(reasons, {"invalid_json", "missing_required:temperature_c",
                                   "out_of_range:temperature_c"})

    def test_enrichment_and_extras_persisted(self):
        self.p.process_batch([enc({"device_id": "ber-7", "ts": NOW, "temp_c": 20, "rssi": -60})])
        row = self.wh.conn.execute(
            "SELECT region, temperature_f, extras_json FROM sensor_readings").fetchone()
        self.assertEqual(row, ("eu-central", 68.0, '{"rssi": -60}'))

    def test_strict_mode_rejects_additive_drift(self):
        strict = Pipeline(self.wh, Monitor(), compat_mode="strict")
        ins, dead = strict.process_batch([enc({"device_id": "a", "ts": NOW, "temp_c": 1, "new": 1})])
        self.assertEqual((ins, dead), (0, 1))

    def test_invalid_compat_mode(self):
        with self.assertRaises(ValueError):
            Pipeline(self.wh, compat_mode="yolo")

    def test_duplicates_and_replays_are_idempotent(self):
        msg = enc({"device_id": "a", "ts": NOW, "temp_c": 20})
        self.p.process_batch([msg, msg])
        self.assertEqual(self.count("sensor_readings"), 1)
        self.p.dedup = Deduplicator()               # simulate restart, then replay
        self.p.process_batch([msg])
        self.assertEqual(self.count("sensor_readings"), 1)

    def test_high_dlq_rate_alerts(self):
        self.p.process_batch([b"x"] * 30)
        self.assertIn("HIGH_DLQ_RATE", [k for k, _ in self.p.monitor.alerts])

    def test_sink_retry_recovers(self):
        original, state = self.wh.write_batch, {"n": 0}

        def flaky(*a):
            state["n"] += 1
            if state["n"] < 3:
                raise RuntimeError("warehouse unavailable")
            return original(*a)
        self.wh.write_batch = flaky
        ins, _ = self.p.process_batch([enc({"device_id": "a", "ts": NOW, "temp_c": 20})])
        self.assertEqual((ins, state["n"]), (1, 3))

    def test_sink_failure_propagates_and_is_not_committed(self):
        def broken(*a):
            raise RuntimeError("down")
        self.wh.write_batch = broken
        src = IterableSource([enc({"device_id": "a", "ts": NOW, "temp_c": 20})])
        with self.assertRaises(RuntimeError):
            self.p.run(src)
        self.assertEqual(src.commits, 0)            # offsets uncommitted -> redelivery
        self.assertIn("SINK_FAILURE", [k for k, _ in self.p.monitor.alerts])

    def test_end_to_end_simulation(self):
        src = IterableSource(generate(500))
        self.p.batch_size = 100
        self.p.run(src)
        self.assertGreaterEqual(src.commits, 5)
        self.assertGreater(self.count("sensor_readings"), 400)
        self.assertGreaterEqual(self.count("schema_registry"), 3)
        self.assertEqual(self.p.monitor.metrics["ingested"], self.count("sensor_readings"))


if __name__ == "__main__":
    unittest.main()
