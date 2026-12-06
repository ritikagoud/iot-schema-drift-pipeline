"""CLI entry point.

  python -m iot_pipeline.main --source simulate --count 1000
  python -m iot_pipeline.main --compat-mode strict
  python -m iot_pipeline.main --source kafka --topic iot.telemetry --bootstrap localhost:9092
"""
from __future__ import annotations

import argparse
import logging

from .monitoring import Monitor
from .pipeline import Pipeline
from .simulator import generate
from .sources import IterableSource, KafkaSource
from .warehouse import Warehouse


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--source", choices=["simulate", "kafka"], default="simulate")
    ap.add_argument("--count", type=int, default=1000, help="messages to simulate")
    ap.add_argument("--topic", default="iot.telemetry")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--db", default="warehouse.db")
    ap.add_argument("--batch-size", type=int, default=200)
    ap.add_argument("--compat-mode", choices=["lenient", "strict"], default="lenient",
                    help="lenient: accept additive drift; strict: dead-letter unknown fields")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    source = (IterableSource(generate(args.count)) if args.source == "simulate"
              else KafkaSource(args.topic, args.bootstrap))
    pipeline = Pipeline(Warehouse(args.db), Monitor(), batch_size=args.batch_size,
                        compat_mode=args.compat_mode)
    pipeline.run(source)

    print("\nMetrics:", dict(pipeline.monitor.metrics))
    print(f"Alerts raised: {len(pipeline.monitor.alerts)}")
    for kind, msg in pipeline.monitor.alerts:
        print(f"  [{kind}] {msg}")


if __name__ == "__main__":
    main()
