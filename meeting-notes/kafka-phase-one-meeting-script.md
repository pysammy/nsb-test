# Kafka Phase 1 Meeting Script

## Three-minute update and demo

### Opening — about 30 seconds

“I completed the first Python Kafka integration for NSB. I kept the existing
socket and RabbitMQ paths intact, so Kafka is an optional backend selected by
the client.

The Phase 1 path is application to Kafka, Kafka to the system-wide simulator,
and then back through Kafka to the destination application. I also included an
optional Redis mode for payload offloading.”

### Direct Kafka demonstration — about 45 seconds

“This first run keeps the payload directly in Kafka. I am using a generated
256-kilobyte payload so the byte count and checksum are easy to verify.

The clients complete INIT and PING through the Kafka configuration daemon. The
application publishes the ingress record, and Kafka carries both the metadata
and the payload.

The simulator receives it with the partition key and message ID. It posts the
result back to the application's egress topic. At the end, the payload size,
checksum, partition key, and message ID all match.”

### Redis demonstration — about 60 seconds

“The second run enables Redis offloading. The client API and routing stay the
same, but the payload bytes now go into Redis. Kafka carries the smaller
Protobuf envelope with the Redis key and routing metadata.

At this pause, Redis contains one key holding the 256-kilobyte ingress payload,
and Kafka has the ingress record. When the simulator fetches the message, it
retrieves the payload and the ingress key is removed.

The simulator then creates a new Redis key for the return path. The application
receives the response, checks out that payload, and removes the second key. The
final checksum matches the original, and Redis finishes with zero keys.”

### Verification and next step — about 30 seconds

“I covered the configuration flow, ordering by partition key, the unified
client round trip, malformed-message DLQ handling, Kafka restart redelivery,
and the Redis payload lifecycle. The same direct and Redis demos also run in
CI.

After Phase 1 is reviewed, the next focused step is C++ Kafka client parity and
a Python-to-C++ interoperability test. I am leaving per-node simulator routing
and production cluster hardening for later phases.”

## Short version if time is limited

“I added Kafka as an optional Python backend without changing the existing
socket or RabbitMQ paths. The demo shows a complete application to simulator to
application round trip while preserving the partition key and message ID.

I also added an optional Redis mode. In that mode, Redis holds the payload and
Kafka carries the routing envelope and Redis reference. The demo visibly shows
each Redis key being created, consumed, and removed, followed by a matching
payload checksum.

The flow has unit, live integration, demo, and CI coverage. The next step is C++
Kafka parity and cross-language testing.”

## Likely follow-up questions

### Why add Kafka when socket and RabbitMQ already exist?

“Kafka gives the integration durable records, partition-based ordering, consumer
groups, and replay-oriented delivery. I kept it optional because the goal is to
add a transport choice rather than replace working mechanisms immediately.”

### What does Redis add?

“Redis keeps larger payload bytes outside Kafka. Kafka then focuses on routing
metadata and the payload reference. That can reduce the amount of large binary
data carried through broker records.”

### Is Redis always required?

“No. Direct Kafka payloads remain the default. Redis is enabled explicitly in
the daemon and client configuration.”

### Why is there no automatic payload-size threshold?

“I kept Phase 1 deterministic and easy to reason about. Redis mode currently
offloads all payloads, while normal mode keeps all payloads in Kafka. A threshold
policy can be added later if real workload measurements justify it.”

### What does the partition key do?

“Kafka hashes the partition key to select a partition. Messages using the same
key stay ordered within that partition. The default key is the source ID, so
messages from one source remain in order.”

### What does the message ID do?

“Kafka delivery is at least once, so a record can be delivered again after a
restart. The message ID identifies the same logical message across a
redelivery, which allows duplicate detection.”

### What is the source ID?

“The source ID identifies the application client that created the message. It
is routing metadata and is also the default partition key.”

### Are clients grouped by source ID?

“Not exactly. The source ID is the default Kafka record key, so it affects
partition placement and ordering. Kafka consumer groups separately control
which simulator instance receives each ingress record.”

### Is this using only one Kafka node?

“Yes. The local setup uses one KRaft broker because Phase 1 is for development,
testing, and demonstration. Replication and multi-broker deployment belong to
production hardening later.”

### What exactly was tested?

“The broker-free tests cover settings, topic naming, role validation, daemon
configuration, and Protobuf compatibility. The live tests cover INIT and PING,
per-key ordering, raw ingress-to-egress transport, the public client API, DLQ
routing, restart redelivery, and a 256-kilobyte Redis-backed round trip.”

### Does Redis mode preserve Kafka's at-least-once guarantee?

“Not fully in Phase 1. The existing NSB Redis connector removes a payload when
it is checked out. A crash between that checkout and the Kafka offset commit can
leave a redelivered Kafka record with a missing Redis key. The limitation is
documented, and acknowledgement-coupled cleanup is a later reliability task.”

### Why not solve that Redis crash window now?

“I wanted Phase 1 to demonstrate the integration through the existing NSB
payload behavior without introducing a new acknowledgement protocol. The
current scope is explicit, tested, and small. The reliability change can be
designed separately with clear failure tests.”

### What comes immediately after Phase 1?

“The next step is C++ Kafka client parity, followed by a cross-language test
where Python and C++ clients complete the same message flow. Per-node routing,
multi-broker deployment, security, and performance tuning stay in later
phases.”
