"""Broker-free contract tests for the NSB Kafka backend."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
import importlib
from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[2]
for path in (REPO_ROOT, REPO_ROOT / "python"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))


class KafkaSettingsTests(unittest.TestCase):
    def setUp(self):
        self.kafka = importlib.import_module("kafka.nsb_kafka")

    def test_settings_defaults_are_local_and_backend_scoped(self):
        settings = self.kafka.KafkaSettings()

        self.assertTrue(is_dataclass(settings))
        self.assertEqual(settings.bootstrap_servers, "localhost:9092")
        self.assertEqual(settings.topic_prefix, "nsb")
        self.assertIsNone(settings.consumer_group)
        self.assertEqual(settings.request_timeout, 10.0)
        self.assertEqual(settings.poll_interval, 0.1)

    def test_custom_topic_prefix_applies_to_every_topic(self):
        settings = self.kafka.KafkaSettings(topic_prefix="experiment")

        self.assertEqual(settings.config_request, "experiment.config.request")
        self.assertEqual(
            settings.config_response("app-7"),
            "experiment.config.response.app-7",
        )
        self.assertEqual(settings.ingress, "experiment.ingress")
        self.assertEqual(
            settings.egress("node-3"), "experiment.egress.node-3"
        )
        self.assertEqual(settings.dlq, "experiment.dlq")

    def test_topics_for_distinct_clients_do_not_collide(self):
        settings = self.kafka.KafkaSettings()

        self.assertNotEqual(
            settings.config_response("first"),
            settings.config_response("second"),
        )
        self.assertNotEqual(
            settings.egress("first"),
            settings.egress("second"),
        )

    def test_interface_rejects_an_unknown_role_before_connecting(self):
        settings = self.kafka.KafkaSettings(bootstrap_servers="invalid:1")

        with self.assertRaises((TypeError, ValueError)):
            self.kafka.KafkaInterface(settings, "client-1", role="operator")

    def test_daemon_config_defaults_match_system_wide_pull_mode(self):
        daemon_module = importlib.import_module("kafka.nsb_daemon")
        config = daemon_module.NSBKafkaDaemonConfig()

        self.assertTrue(is_dataclass(config))
        values = asdict(config)
        self.assertEqual(values["sys_mode"], 0)
        self.assertEqual(values["sim_mode"], 0)
        self.assertFalse(values["use_db"])
        self.assertEqual(values["db_address"], "localhost")
        self.assertEqual(values["db_port"], 6379)
        self.assertEqual(values["db_num"], 0)


class ProtobufCompatibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.pb = importlib.import_module("proto.nsb_pb2")
        except (ImportError, RuntimeError) as exc:
            raise unittest.SkipTest(
                f"generated Python protobuf is unavailable: {exc}"
            ) from exc

    def test_routing_metadata_round_trips(self):
        original = self.pb.nsbm()
        original.metadata.src_id = "source"
        original.metadata.dest_id = "destination"
        original.metadata.payload_size = 4
        original.metadata.partition_key = "source"
        original.metadata.message_id = "message-123"
        original.payload = b"data"

        decoded = self.pb.nsbm.FromString(original.SerializeToString())

        self.assertEqual(decoded.metadata.partition_key, "source")
        self.assertEqual(decoded.metadata.message_id, "message-123")
        self.assertEqual(decoded.payload, b"data")

    def test_legacy_wire_payload_parses_with_new_schema(self):
        # A legacy message simply omits the newly added fields. Protobuf must
        # preserve its existing fields and expose empty defaults for new ones.
        legacy = self.pb.nsbm()
        legacy.metadata.src_id = "legacy-source"
        legacy.metadata.dest_id = "legacy-destination"
        legacy.payload = b"legacy"

        decoded = self.pb.nsbm.FromString(legacy.SerializeToString())

        self.assertEqual(decoded.metadata.src_id, "legacy-source")
        self.assertEqual(decoded.metadata.dest_id, "legacy-destination")
        self.assertEqual(decoded.metadata.partition_key, "")
        self.assertEqual(decoded.metadata.message_id, "")


if __name__ == "__main__":
    unittest.main()
