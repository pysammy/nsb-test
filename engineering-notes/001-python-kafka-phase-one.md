# 001 — Python Kafka Phase 1

## What changed

- Added Kafka as an optional Python backend.
- Added `partition_key` and `message_id` to the existing Protobuf envelope.
- Added a small Kafka configuration daemon and local single-broker Compose file.
- Added focused unit, integration, CI, and demo coverage.

## Design choices

- Preserve the existing client methods and select Kafka with
  `backend="kafka"`.
- Support only the system-wide simulator model in Phase 1.
- Store payload bytes directly in Kafka records.
- Default the partition key to `src_id` for per-source ordering.
- Use manual offset commits and document delivery as at least once.
- Send malformed records to a DLQ so they do not block a partition.

## Verification

- Broker-free unit tests cover settings, topics, roles, and Protobuf compatibility.
- Live tests cover control messages, ordering, both client interfaces, DLQ
  routing, and restart redelivery.
- The Python-only end-to-end demo completes a full round trip.
- Existing socket and RabbitMQ paths remain available.

## Left for later

- Redis payload offloading.
- C++ Kafka clients and cross-language tests.
- Per-node simulator ownership.
- Production security, replication, and deployment configuration.
