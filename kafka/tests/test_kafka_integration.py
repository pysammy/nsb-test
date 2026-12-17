"""Opt-in integration tests for a locally running NSB Kafka broker."""

from __future__ import annotations

import importlib
import os
from pathlib import Path
import sys
import threading
import time
import unittest
import uuid


REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT, REPO_ROOT / "python"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


INTEGRATION_ENABLED = os.environ.get("NSB_KAFKA_INTEGRATION") == "1"
BROKER = os.environ.get("NSB_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_ENABLED = os.environ.get("NSB_KAFKA_REDIS") == "1"
REDIS_HOST = os.environ.get("NSB_REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("NSB_REDIS_PORT", "6379"))
REDIS_DB = int(os.environ.get("NSB_REDIS_DB", "13"))


def _broker_is_ready(address: str) -> bool:
    try:
        from confluent_kafka.admin import AdminClient

        AdminClient({"bootstrap.servers": address}).list_topics(timeout=5)
        return True
    except Exception:
        return False


def _create_topics(settings) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    topic_partitions = {
        settings.config_request: 1,
        settings.config_response("control-app"): 1,
        settings.ingress: 6,
        settings.egress("control-app"): 1,
        settings.egress("source"): 1,
        settings.egress("sender"): 1,
        settings.egress("receiver"): 1,
        settings.dlq: 1,
    }
    admin = AdminClient({"bootstrap.servers": settings.bootstrap_servers})
    futures = admin.create_topics(
        [
            NewTopic(topic, num_partitions=partitions, replication_factor=1)
            for topic, partitions in topic_partitions.items()
        ]
    )
    for future in futures.values():
        future.result(timeout=settings.request_timeout)


def _data_message(pb, payload: bytes, *, source: str, destination: str, index: int):
    message = pb.nsbm()
    message.manifest.op = pb.nsbm.Manifest.SEND
    message.manifest.og = pb.nsbm.Manifest.APP_CLIENT
    message.manifest.code = pb.nsbm.Manifest.MESSAGE
    message.metadata.src_id = source
    message.metadata.dest_id = destination
    message.metadata.payload_size = len(payload)
    message.metadata.partition_key = source
    message.metadata.message_id = f"{source}-{index}"
    message.payload = payload
    return message


def _poll_record(consumer, timeout: float = 10):
    """Poll through assignment events until a real Kafka record arrives."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = consumer.poll(min(0.25, deadline - time.monotonic()))
        if record is None:
            continue
        if record.error():
            continue
        return record
    return None


@unittest.skipUnless(
    INTEGRATION_ENABLED,
    "set NSB_KAFKA_INTEGRATION=1 to run Docker-backed Kafka tests",
)
class KafkaLifecycleIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not _broker_is_ready(BROKER):
            raise unittest.SkipTest(f"Kafka broker is not available at {BROKER}")

        cls.kafka = importlib.import_module("kafka.nsb_kafka")
        cls.daemon_module = importlib.import_module("kafka.nsb_daemon")
        cls.prefix = f"nsb-test-{uuid.uuid4().hex}"
        cls.settings = cls.kafka.KafkaSettings(
            bootstrap_servers=BROKER,
            topic_prefix=cls.prefix,
            request_timeout=10.0,
            poll_interval=0.05,
        )
        _create_topics(cls.settings)
        cls.daemon = cls.daemon_module.NSBKafkaDaemon(
            cls.settings, cls.daemon_module.NSBKafkaDaemonConfig()
        )
        cls.daemon_thread = threading.Thread(target=cls.daemon.start, daemon=True)
        cls.daemon_thread.start()
        time.sleep(1)

    @classmethod
    def tearDownClass(cls):
        cls.daemon.stop()
        cls.daemon_thread.join(timeout=10)
        if cls.daemon_thread.is_alive():
            raise AssertionError("Kafka daemon did not stop within 10 seconds")

    def test_control_init_and_ping(self):
        with self.kafka.KafkaInterface(self.settings, "control-app", role="app") as app:
            pb = importlib.import_module("proto.nsb_pb2")

            init = pb.nsbm()
            init.manifest.op = pb.nsbm.Manifest.INIT
            init.manifest.og = pb.nsbm.Manifest.APP_CLIENT
            init.manifest.code = pb.nsbm.Manifest.CLIENT_REQUEST
            init.intro.identifier = "control-app"
            app.send_ctrl(init.SerializeToString())
            init_response = app.recv_ctrl(timeout=10)
            self.assertIsNotNone(init_response)
            parsed_init = pb.nsbm.FromString(init_response)
            self.assertEqual(parsed_init.manifest.op, pb.nsbm.Manifest.INIT)
            self.assertEqual(parsed_init.manifest.code, pb.nsbm.Manifest.SUCCESS)

            ping = pb.nsbm()
            ping.manifest.op = pb.nsbm.Manifest.PING
            ping.manifest.og = pb.nsbm.Manifest.APP_CLIENT
            ping.manifest.code = pb.nsbm.Manifest.CLIENT_REQUEST
            ping.intro.identifier = "control-app"
            app.send_ctrl(ping.SerializeToString())
            ping_response = app.recv_ctrl(timeout=10)
            self.assertIsNotNone(ping_response)
            parsed_ping = pb.nsbm.FromString(ping_response)
            self.assertEqual(parsed_ping.manifest.op, pb.nsbm.Manifest.PING)
            self.assertEqual(parsed_ping.manifest.code, pb.nsbm.Manifest.SUCCESS)

    def test_partition_keys_preserve_per_key_order(self):
        pb = importlib.import_module("proto.nsb_pb2")
        count = 100
        payloads = [f"ordered-{index:03d}".encode() for index in range(count)]

        with self.kafka.KafkaInterface(self.settings, "source", role="app") as app:
            with self.kafka.KafkaInterface(self.settings, "simulator", role="sim") as sim:
                for index, payload in enumerate(payloads):
                    record = _data_message(
                        pb,
                        payload,
                        source="source",
                        destination="destination",
                        index=index,
                    )
                    app.send_data(
                        record.SerializeToString(),
                        dest_id="destination",
                        partition_key="source",
                    )

                received = []
                deadline = time.monotonic() + 30
                while len(received) < count and time.monotonic() < deadline:
                    message = sim.recv_data(timeout=1)
                    if message is not None:
                        decoded = pb.nsbm.FromString(message)
                        if decoded.metadata.src_id == "source":
                            received.append(decoded.payload)

                per_key_expected = {
                    "flow-a": [f"a-{index:02d}".encode() for index in range(20)],
                    "flow-b": [f"b-{index:02d}".encode() for index in range(20)],
                }
                for index in range(20):
                    for source in ("flow-a", "flow-b"):
                        record = _data_message(
                            pb,
                            per_key_expected[source][index],
                            source=source,
                            destination="destination",
                            index=index,
                        )
                        app.send_data(
                            record.SerializeToString(), partition_key=source
                        )

                per_key_received = {"flow-a": [], "flow-b": []}
                deadline = time.monotonic() + 20
                while (
                    sum(map(len, per_key_received.values())) < 40
                    and time.monotonic() < deadline
                ):
                    message = sim.recv_data(timeout=1)
                    if message is not None:
                        decoded = pb.nsbm.FromString(message)
                        if decoded.metadata.src_id in per_key_received:
                            per_key_received[decoded.metadata.src_id].append(
                                decoded.payload
                            )

        self.assertEqual(received, payloads)
        self.assertEqual(per_key_received, per_key_expected)

    def test_full_ingress_to_egress_lifecycle(self):
        pb = importlib.import_module("proto.nsb_pb2")
        payload = b"round-trip-payload"
        outgoing = _data_message(
            pb, payload, source="sender", destination="receiver", index=1
        )

        with self.kafka.KafkaInterface(self.settings, "sender", role="app") as sender:
            with self.kafka.KafkaInterface(self.settings, "receiver", role="app") as receiver:
                with self.kafka.KafkaInterface(
                    self.settings, "system-simulator", role="sim"
                ) as simulator:
                    sender.send_data(
                        outgoing.SerializeToString(),
                        dest_id="receiver",
                        partition_key="sender",
                    )
                    fetched = simulator.recv_data(timeout=10)
                    self.assertIsNotNone(fetched)
                    forwarded = pb.nsbm.FromString(fetched)
                    self.assertEqual(forwarded.payload, payload)
                    forwarded.manifest.op = pb.nsbm.Manifest.POST
                    forwarded.manifest.og = pb.nsbm.Manifest.SIM_CLIENT

                    simulator.send_data(
                        forwarded.SerializeToString(),
                        dest_id="receiver",
                        partition_key="sender",
                    )
                    delivered = receiver.recv_data(timeout=10)

        self.assertIsNotNone(delivered)
        self.assertEqual(pb.nsbm.FromString(delivered).payload, payload)

    def test_unified_clients_complete_the_public_backend_lifecycle(self):
        from rabbit.nsb_unified import NSBAppClient, NSBSimClient

        app_id = f"unified-app-{uuid.uuid4().hex}"
        sim_id = f"unified-sim-{uuid.uuid4().hex}"
        with NSBAppClient(
            app_id,
            "localhost",
            9092,
            backend="kafka",
            topic_prefix=self.prefix,
        ) as app:
            with NSBSimClient(
                sim_id,
                "localhost",
                9092,
                backend="kafka",
                topic_prefix=self.prefix,
            ) as simulator:
                app.send(app_id, b"unified-round-trip")
                pending = simulator.fetch(timeout=10)
                self.assertIsNotNone(pending)
                self.assertEqual(pending.payload, b"unified-round-trip")
                simulator.post(
                    pending.src_id,
                    pending.dest_id,
                    pending.payload,
                    pending.partition_key,
                    pending.message_id,
                )
                delivered = app.receive(timeout=10)

        self.assertIsNotNone(delivered)
        self.assertEqual(delivered.payload, b"unified-round-trip")
        self.assertEqual(delivered.message_id, pending.message_id)

    @unittest.skipUnless(
        REDIS_ENABLED,
        "set NSB_KAFKA_REDIS=1 to run Redis payload-offloading coverage",
    )
    def test_redis_payload_offloading_lifecycle(self):
        import redis

        from rabbit.nsb_unified import NSBAppClient, NSBSimClient

        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB)
        self.assertTrue(redis_client.ping(), "Redis must be reachable when enabled")
        redis_client.flushdb()

        prefix = f"{self.prefix}.redis.{uuid.uuid4().hex}"
        settings = self.kafka.KafkaSettings(
            bootstrap_servers=BROKER,
            topic_prefix=prefix,
            request_timeout=10,
            poll_interval=0.05,
        )
        _create_topics(settings)
        daemon = self.daemon_module.NSBKafkaDaemon(
            settings,
            self.daemon_module.NSBKafkaDaemonConfig(
                use_db=True,
                db_address=REDIS_HOST,
                db_port=REDIS_PORT,
                db_num=REDIS_DB,
            ),
        )
        daemon_thread = threading.Thread(target=daemon.start, daemon=True)
        daemon_thread.start()
        time.sleep(1)

        app_id = f"redis-app-{uuid.uuid4().hex}"
        sim_id = f"redis-sim-{uuid.uuid4().hex}"
        payload = bytes(range(256)) * 1024
        try:
            with NSBAppClient(
                app_id,
                "localhost",
                9092,
                backend="kafka",
                topic_prefix=prefix,
            ) as app:
                with NSBSimClient(
                    sim_id,
                    "localhost",
                    9092,
                    backend="kafka",
                    topic_prefix=prefix,
                ) as simulator:
                    self.assertTrue(app.cfg.use_db)
                    self.assertEqual(app.cfg.db_num, REDIS_DB)

                    ingress_key = app.send(app_id, payload)
                    self.assertIsNotNone(ingress_key)
                    self.assertEqual(redis_client.get(ingress_key), payload)

                    pending = simulator.fetch(timeout=10)
                    self.assertIsNotNone(pending)
                    self.assertEqual(pending.payload, payload)
                    self.assertIsNone(redis_client.get(ingress_key))

                    egress_key = simulator.post(
                        pending.src_id,
                        pending.dest_id,
                        pending.payload,
                        pending.partition_key,
                        pending.message_id,
                    )
                    self.assertIsNotNone(egress_key)
                    self.assertNotEqual(egress_key, ingress_key)
                    self.assertEqual(redis_client.get(egress_key), payload)

                    delivered = app.receive(timeout=10)
                    self.assertIsNotNone(delivered)
                    self.assertEqual(delivered.payload, payload)
                    self.assertEqual(delivered.message_id, pending.message_id)
                    self.assertIsNone(redis_client.get(egress_key))
        finally:
            daemon.stop()
            daemon_thread.join(timeout=10)
            redis_client.flushdb()
            redis_client.close()

        self.assertFalse(daemon_thread.is_alive())

    def test_malformed_record_reaches_dlq_without_stopping_consumer(self):
        from confluent_kafka import Consumer, Producer

        dlq_consumer = Consumer(
            {
                "bootstrap.servers": BROKER,
                "group.id": f"{self.prefix}.dlq-test.{uuid.uuid4().hex}",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        dlq_consumer.subscribe([self.settings.dlq])
        # Poll once so the consumer is assigned before the malformed record is
        # forwarded; otherwise `latest` could begin after that record.
        dlq_consumer.poll(1)
        producer = Producer({"bootstrap.servers": BROKER})
        producer.produce(self.settings.ingress, value=b"not-a-protobuf", key="bad")
        producer.flush(10)

        try:
            with self.kafka.KafkaInterface(
                self.settings, f"dlq-sim-{uuid.uuid4().hex}", role="sim"
            ) as simulator:
                self.assertIsNone(simulator.recv_data(timeout=2))
            record = _poll_record(dlq_consumer)
        finally:
            dlq_consumer.close()

        self.assertIsNotNone(record)
        self.assertEqual(record.value(), b"not-a-protobuf")
        headers = dict(record.headers() or [])
        self.assertEqual(headers.get("nsb-source-topic"), self.settings.ingress.encode())
        self.assertIn(b"parsing", headers.get("nsb-error", b"").lower())

    def test_uncommitted_record_is_redelivered_after_consumer_restart(self):
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient, NewTopic

        pb = importlib.import_module("proto.nsb_pb2")
        restart_prefix = f"{self.prefix}.restart.{uuid.uuid4().hex}"
        restart_group = f"{restart_prefix}.consumer"
        restart_settings = self.kafka.KafkaSettings(
            bootstrap_servers=BROKER,
            topic_prefix=restart_prefix,
            consumer_group=restart_group,
            request_timeout=10,
            poll_interval=0.05,
        )
        outgoing = _data_message(
            pb,
            b"restart-redelivery",
            source="restart-source",
            destination="restart-destination",
            index=1,
        )
        producer = Producer({"bootstrap.servers": BROKER})
        admin = AdminClient({"bootstrap.servers": BROKER})
        admin.create_topics(
            [NewTopic(restart_settings.ingress, 1, 1)]
        )[restart_settings.ingress].result(timeout=10)

        first_consumer = self.kafka.KafkaInterface(
            restart_settings, f"first-sim-{uuid.uuid4().hex}", role="sim"
        )
        producer.produce(
            restart_settings.ingress,
            value=outgoing.SerializeToString(),
            key="restart-source",
        )
        producer.flush(10)
        first_delivery = first_consumer.recv_data(timeout=10)
        self.assertIsNotNone(first_delivery)
        first_consumer.abort()

        with self.kafka.KafkaInterface(
            restart_settings, f"restart-sim-{uuid.uuid4().hex}", role="sim"
        ) as restarted:
            redelivered = restarted.recv_data(timeout=10)

        self.assertIsNotNone(redelivered)
        decoded = pb.nsbm.FromString(redelivered)
        self.assertEqual(decoded.metadata.message_id, "restart-source-1")


if __name__ == "__main__":
    unittest.main()
