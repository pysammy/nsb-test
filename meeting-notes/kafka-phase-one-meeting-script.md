# Kafka Phase 1 Meeting Script

## Before speaking

Open one terminal at the repository root and increase the font size. Run:

```bash
./kafka/run_phase1_demo.sh
```

No virtual-environment activation or manual export is needed. The command runs
for roughly one minute and stops its containers when finished. Speak while the
sections appear, then use the final PASS summary as the conclusion.

## Detailed four-minute conversation script

### Opening while the launcher starts — about 25 seconds

“I completed Phase 1 of the Python Kafka integration for NSB. I kept the socket
and RabbitMQ backends available, so this is an additional transport option and
not a replacement forced onto existing users.

I put the complete demonstration behind one command. It validates the local
environment, starts Kafka and Redis, runs both payload modes, executes the
automated tests, and cleans up afterward.”

### When the architecture comparison appears — about 45 seconds

“This first section shows the architectural difference.

In the original socket path, the NSB daemon handles configuration and also sits
in the data path as the message router. An application sends data to the daemon,
the daemon routes it to the simulator, and the return path passes through the
daemon again.

RabbitMQ already changed that model. Its daemon provides configuration during
initialization, while the broker routes the actual data through queues.

The Kafka integration follows that broker-based separation. The Kafka daemon
handles the control plane—INIT, PING, and configuration. The Kafka broker
handles the data plane through an ingress topic and destination-specific egress
topics.”

### Explain payload before the first demo — about 30 seconds

“A payload is the actual application data NSB is transporting. It could be a
simulated network packet, an event, a serialized object, or a block of file
data. It is separate from routing metadata such as the source, destination,
partition key, and message ID.

For this demo I generate exactly 256 kilobytes of deterministic binary data. I
show its size and SHA-256 checksum before and after delivery, so the result
proves byte-for-byte equality instead of only printing a success message.”

### When preflight checks pass — about 20 seconds

“The launcher is using the repository's Python 3.12 environment, the matching
Protobuf 7.34.1 runtime, and the generated NSB message binding. It then checks
that both Kafka and Redis are healthy.

This also removes the import issue I hit earlier because the launcher sets the
generated Python module path internally.”

### During Demo A, direct Kafka payload — about 45 seconds

“This first round trip stores the payload directly in the Kafka record.

The application and simulator both complete INIT and PING through the Kafka
daemon. That proves the daemon is reachable over the Kafka control topics and
returns usable client configuration.

The application then publishes the 256-kilobyte message to the ingress topic.
The system-wide simulator consumes it and publishes it to the application's
egress topic. The application receives the result.

The payload size and checksum match, and the partition key and message ID remain
unchanged through the full application-to-simulator-to-application path.”

### During Demo B, Redis payload offloading — about 50 seconds

“The second round trip keeps the same client API and Kafka routing, but enables
Redis payload offloading.

The payload bytes are stored in Redis. Kafka carries the Protobuf routing
envelope and the Redis key instead of carrying the 256-kilobyte body directly.
The simulator uses that key to retrieve the ingress payload, then creates a new
Redis key for the response path.

The application retrieves the returned payload. The two successful-path keys
are removed, Redis finishes empty, and the final checksum still matches the
original checksum. The Kafka offset output also shows that an ingress record was
actually written to a broker partition.”

### When the automated tests run — about 35 seconds

“The terminal now runs seven broker-free unit tests and seven live integration
tests.

The unit tests cover configuration defaults, topic naming, backend roles, and
Protobuf compatibility. The live tests cover daemon INIT and PING, ordering by
partition key, the raw Kafka transport, the public NSB client API, malformed
messages going to the dead-letter topic, redelivery after a consumer restart,
and the Redis-backed 256-kilobyte lifecycle.”

### Final summary — about 30 seconds

“The final table separates what has actually been proven.

The control plane passed because the Kafka daemon answered INIT and PING for
both client roles. The data plane passed because both payload modes completed a
full round trip. Message integrity passed because the size and checksum matched.
Routing metadata passed because the partition key and message ID were preserved.

The next focused phase is C++ Kafka client parity and a Python-to-C++
interoperability test. Per-node simulator routing, production Kafka security,
multi-broker replication, and crash-safe Redis acknowledgement remain later
work.”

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

## What the demo proves—and what it does not

### Proven in Phase 1

- Python clients can select `backend="kafka"` through the unified API.
- The Kafka daemon answers INIT and PING over Kafka control topics.
- The daemon gives both client roles consistent system and Redis settings.
- An application can publish an ingress record.
- A system-wide simulator can consume the ingress record.
- The simulator can publish to the application's egress topic.
- The application can receive the result.
- Same-key records preserve their per-partition order.
- Message IDs survive the round trip and can identify redelivery.
- Malformed Protobuf records move to the DLQ.
- Uncommitted Kafka records can be delivered after consumer restart.
- Redis can hold the payload while Kafka carries its reference.

### Not claimed in Phase 1

- The existing C++ daemon or C++ clients can use Kafka yet.
- Redis payload checkout is crash-safe under every failure window.
- A single local Kafka broker represents a production cluster.
- The demo is a throughput or latency benchmark.
- Per-node simulator ownership is implemented.

## Likely follow-up questions

### What exactly is the payload in this demo?

“The payload is the 256-kilobyte binary body created by the application client.
It represents the application data NSB is transporting. The source,
destination, partition key, message ID, and payload size are metadata around
that body.”

### Why use generated bytes instead of a short text message?

“A short string proves the route but does not make payload offloading very
visible. A 256-kilobyte deterministic payload is large enough to demonstrate
the storage choice, and its checksum gives a compact byte-for-byte integrity
check.”

### How does this prove that the Kafka daemon is working?

“The demo runs the real `NSBKafkaDaemon` implementation in a background thread,
not a mock. Both clients send INIT and PING requests through Kafka control
topics. The daemon consumes those requests and publishes client-specific
responses. The clients cannot finish initialization or reach the data demo if
those responses are missing or invalid.”

### Is the daemon routing the Kafka data messages?

“No, and that is intentional. In Kafka Phase 1, the daemon is the control-plane
configuration service. Kafka is the data-plane router. The application
publishes to ingress, the simulator consumes ingress, and the simulator
publishes to the application's egress topic.”

### Why run the daemon inside the demo process?

“It keeps the meeting demonstration self-contained and removes a second manual
service command. It is still the same daemon class and Kafka topic protocol used
by the standalone `python -m kafka.nsb_daemon` entry point.”

### How is this compared with the older socket model?

“The functional lifecycle is the comparison point: initialize, send, fetch,
post, and receive. In socket mode, the daemon handles both configuration and
message routing. In Kafka mode, the daemon handles configuration while the
broker handles message routing and storage. The demo proves functional parity
for the Python system-wide flow; it does not claim a performance comparison.”

### How is Kafka different from the existing RabbitMQ model?

“Both are broker-based and keep their daemons focused on configuration. Kafka
adds a partitioned append-only record model, consumer groups, manual offset
commits, replay-oriented redelivery, and the dead-letter flow implemented in
this phase. RabbitMQ uses exchanges and queues with its own delivery model.”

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

### What does the Kafka offset output show?

“It shows the end offset for each ingress partition. The partition with an
offset of one accepted one record during the Redis demonstration. That is
broker-level evidence in addition to the client success output.”

### Is the final PASS line enough by itself?

“The final line is only a summary. The evidence is printed above it: daemon INIT
and PING, broker health, Redis health, payload sizes, checksums, message IDs,
partition keys, broker offsets, Redis cleanup, and both test-suite results.”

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
