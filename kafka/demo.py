"""Small end-to-end demonstration of the NSB Kafka backend."""

from __future__ import annotations

import argparse
import logging
import threading
import uuid

from kafka.nsb_daemon import NSBKafkaDaemon, NSBKafkaDaemonConfig
from kafka.nsb_kafka import KafkaSettings
from rabbit.nsb_unified import NSBAppClient, NSBSimClient


def _close_client(client: NSBAppClient | NSBSimClient | None) -> None:
    if client is None:
        return
    try:
        client.exit()
    except Exception:
        client.close()


def run_demo(args: argparse.Namespace) -> None:
    suffix = uuid.uuid4().hex[:8]
    topic_prefix = args.topic_prefix or f"nsb-demo-{suffix}"
    app_id = f"demo-app-{suffix}"
    simulator_id = f"demo-sim-{suffix}"
    partition_key = f"demo-flow-{suffix}"
    payload = args.payload.encode("utf-8")

    settings = KafkaSettings(
        bootstrap_servers=f"{args.broker_host}:{args.broker_port}",
        topic_prefix=topic_prefix,
    )
    daemon = NSBKafkaDaemon(
        settings,
        NSBKafkaDaemonConfig(),
    )
    daemon_thread = threading.Thread(
        target=daemon.start,
        name="nsb-kafka-demo-daemon",
        daemon=True,
    )
    daemon_thread.start()

    app: NSBAppClient | None = None
    simulator: NSBSimClient | None = None
    try:
        print("\nNSB Kafka end-to-end demo")
        print(f"  broker:        {settings.bootstrap_servers}")
        print(f"  topic prefix:  {topic_prefix}")
        print("  payload mode:  Kafka bytes")

        app = NSBAppClient(
            app_id,
            args.broker_host,
            args.broker_port,
            backend="kafka",
            topic_prefix=topic_prefix,
        )
        simulator = NSBSimClient(
            simulator_id,
            args.broker_host,
            args.broker_port,
            backend="kafka",
            topic_prefix=topic_prefix,
        )
        if not app.ping() or not simulator.ping():
            raise RuntimeError("Kafka configuration daemon did not answer PING")
        print("  control plane: INIT and PING passed")

        app.send(
            app_id,
            payload,
            partition_key=partition_key,
        )
        fetched = simulator.fetch(timeout=15)
        if fetched is None:
            raise RuntimeError("simulator did not receive the ingress message")
        if fetched.payload != payload:
            raise RuntimeError("simulator received a corrupted payload")
        print("  ingress:       application -> simulator passed")
        print(f"  partition key: {fetched.partition_key}")
        print(f"  message ID:    {fetched.message_id}")
        print(f"  payload bytes: {len(fetched.payload)}")

        simulator.post(
            fetched.src_id,
            fetched.dest_id,
            fetched.payload,
            partition_key=fetched.partition_key,
            message_id=fetched.message_id,
        )
        received = app.receive(timeout=15)
        if received is None:
            raise RuntimeError("application did not receive the egress message")
        if received.payload != payload:
            raise RuntimeError("application received a corrupted payload")
        if received.partition_key != fetched.partition_key:
            raise RuntimeError("partition key changed during the round trip")
        if received.message_id != fetched.message_id:
            raise RuntimeError("message ID changed during the round trip")
        print("  egress:        simulator -> application passed")

        print(f"  payload:       {received.payload.decode('utf-8', errors='replace')}")
        print("\nRESULT: PASS — metadata and payload completed the full round trip.\n")
    finally:
        _close_client(simulator)
        _close_client(app)
        daemon.stop()
        daemon_thread.join(timeout=10)
        if daemon_thread.is_alive():
            raise RuntimeError("Kafka demo daemon did not stop cleanly")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker-host", default="localhost")
    parser.add_argument("--broker-port", type=int, default=9092)
    parser.add_argument(
        "--topic-prefix",
        help="Kafka topic namespace; defaults to a unique demo namespace",
    )
    parser.add_argument("--payload", default="Hello from the NSB Kafka demo")
    args = parser.parse_args()

    # Keep the meeting output focused on the assertions printed by this script.
    logging.basicConfig(level=logging.WARNING, force=True)
    run_demo(args)


if __name__ == "__main__":
    main()
