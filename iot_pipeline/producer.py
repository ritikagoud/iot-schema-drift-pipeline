"""Publish simulated, schema-drifting telemetry to Kafka.

  python -m iot_pipeline.producer --topic iot.telemetry --count 2000 --rate 200
"""
from __future__ import annotations

import argparse
import time

from .simulator import generate


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--topic", default="iot.telemetry")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--count", type=int, default=1000)
    ap.add_argument("--rate", type=float, default=0, help="messages/sec (0 = as fast as possible)")
    args = ap.parse_args()

    from kafka import KafkaProducer  # lazy import
    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    for i, msg in enumerate(generate(args.count), 1):
        producer.send(args.topic, msg)
        if args.rate:
            time.sleep(1 / args.rate)
    producer.flush()
    print(f"published {args.count} simulated messages to {args.topic}")


if __name__ == "__main__":
    main()
