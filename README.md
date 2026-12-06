# Real-Time IoT Ingestion Pipeline with Schema Drift Handling

Consumes JSON telemetry from Kafka, tolerates changing payload schemas without downtime,
validates and enriches records, and loads them into a warehouse in micro-batches.

```
Kafka ─► poll batch ─► decode ─► flatten ─► normalize (alias map) ─► quality rules + dedup
                                   │ breaking drift / bad JSON / bad value
                                   ▼                                         │ ok
                       dead_letter table + alerts          fingerprint → schema_registry (new? ALERT)
                                                                              ▼
                                                      enrich ─► micro-batch sink (retry/backoff) ─► commit offsets
```

## Quick start (no broker needed)
```bash
python -m unittest discover -s tests -v            # 20 tests
python -m iot_pipeline.main --count 1000           # simulated firmware rollout v1 → v2 → v3
python -m iot_pipeline.main --compat-mode strict   # reject additive drift too
```

## With real Kafka
```bash
pip install kafka-python
docker compose up -d                                # single-node KRaft broker
python -m iot_pipeline.producer --count 2000 --rate 500
python -m iot_pipeline.main --source kafka --topic iot.telemetry --bootstrap localhost:9092
```
(`make test | demo | kafka-up | kafka-produce | kafka-consume` are shortcuts.)

## Requirement → implementation
| Requirement | Implementation |
|---|---|
| Streaming consumer | `sources.py` `KafkaSource` (manual commits, at-least-once); `IterableSource` for tests/demo. `producer.py` + `docker-compose.yml` for end-to-end runs. |
| Schema drift strategy | `schema.py`: alias map, flattening, casters, unit converters; fingerprint-based **versioning** in `schema_registry`; **compatibility modes** `lenient` / `strict` (`pipeline.py`). |
| Transform | Field normalization, type casting (epoch s/ms/ISO → UTC), °F→°C, derived `temperature_f`, region enrichment, unmapped fields kept in `extras_json`. |
| Warehouse sink | `warehouse.py`: micro-batch `executemany`, one transaction for rows + dead letters, idempotent PK `(device_id, event_time)`. Swap for Snowflake/BigQuery/Delta via the same two methods. |
| Monitoring & alerting | `monitoring.py`: counters + alerts `SCHEMA_CHANGE`, `UNMAPPED_FIELDS`, `BREAKING_SCHEMA`, `HIGH_DLQ_RATE`, `SINK_FAILURE`; `monitor.handlers` hook for Slack/PagerDuty. |
| Data quality | `quality.py`: range rules, future-timestamp check, LRU de-dup; invalid JSON quarantined. |

## Drift handling matrix
| Drift | Example | Result |
|---|---|---|
| Rename | `device_id` → `deviceId` | mapped, compatible |
| Nesting | `temp_c` → `readings.temp_c` | mapped, compatible |
| Format / type | epoch → ISO; `"50"` vs `50` | cast, compatible |
| Unit | `temp_f` | converted, compatible |
| Additive | new `rssi` | `lenient`: kept in extras + alert · `strict`: dead-lettered |
| Breaking | required field gone / uncastable | dead-lettered + alert, stream keeps running |

## Fault tolerance
* Offsets are committed only **after** a successful sink write (at-least-once).
* Sink writes retry with exponential backoff; on final failure a `SINK_FAILURE` alert fires, nothing is committed, and the batch is redelivered after restart.
* Idempotent upserts make redelivery safe; bad messages never crash the consumer.
* SIGINT/SIGTERM finish the in-flight batch, then close the consumer.
* Schema versions are cached in memory, so the registry is queried once per structure, not per message.

## Layout
```
iot_pipeline/  errors.py schema.py quality.py monitoring.py sources.py warehouse.py
               pipeline.py simulator.py producer.py main.py
tests/         20 unit/integration tests (stdlib unittest)
```
Note: the Kafka path is provided and wired but was verified here only through the in-memory source.
