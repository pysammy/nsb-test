# 001 — Python Kafka Phase 1

## What changed

- Added Kafka as an optional Python backend.
- Added `partition_key` and `message_id` to the existing Protobuf envelope.
- Added a small Kafka configuration daemon and local single-broker Compose file.
- Added optional Redis payload offloading using the existing NSB Redis connector.
- Added focused unit, integration, CI, and demo coverage.
- Added one self-contained meeting launcher that performs setup checks, runs
  both storage modes, executes the tests, and prints a comparison summary.

## Design choices

- Preserve the existing client methods and select Kafka with
  `backend="kafka"`.
- Support only the system-wide simulator model in Phase 1.
- Store payload bytes directly in Kafka by default; enable Redis explicitly when
  payload offloading is required.
- Default the partition key to `src_id` for per-source ordering.
- Use manual offset commits and document delivery as at least once.
- Send malformed records to a DLQ so they do not block a partition.

## Verification

- Broker-free unit tests cover settings, topics, roles, and Protobuf compatibility.
- Live tests cover control messages, ordering, both client interfaces, DLQ
  routing, and restart redelivery.
- The Python-only end-to-end demo completes a full round trip.
- Redis coverage verifies a 256 KiB payload, both Redis checkouts, matching
  message identity, and removal of the successful-path keys.
- Existing socket and RabbitMQ paths remain available.

## Left for later

- C++ Kafka clients and cross-language tests.
- Per-node simulator ownership.
- Production security, replication, and deployment configuration.
- Crash-safe Redis cleanup coupled to Kafka acknowledgements. The existing
  `GETDEL` checkout behavior is preserved and documented for Phase 1.
