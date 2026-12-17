"""Small end-to-end demonstration of the NSB Kafka backend."""

from __future__ import annotations

import argparse
import hashlib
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


def _build_payload(args: argparse.Namespace) -> bytes:
    if args.payload_size is not None:
        if args.payload_size <= 0:
            raise ValueError("payload size must be greater than zero")
        pattern = bytes(range(256))
        repeats, remainder = divmod(args.payload_size, len(pattern))
        return pattern * repeats + pattern[:remainder]
    return (args.payload or "Hello from the NSB Kafka demo").encode("utf-8")


def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()[:16]


def _stage(args: argparse.Namespace, number: int, title: str) -> None:
    if args.step and number > 1:
        input("\nPress Enter to continue... ")
    print(f"\n[{number}/6] {title}")


def run_demo(args: argparse.Namespace) -> None:
    suffix = uuid.uuid4().hex[:8]
    topic_prefix = args.topic_prefix or f"nsb-demo-{suffix}"
    app_id = f"demo-app-{suffix}"
    simulator_id = f"demo-sim-{suffix}"
    partition_key = f"demo-flow-{suffix}"
    payload = _build_payload(args)
    payload_digest = _digest(payload)

    settings = KafkaSettings(
        bootstrap_servers=f"{args.broker_host}:{args.broker_port}",
        topic_prefix=topic_prefix,
    )
    daemon = NSBKafkaDaemon(
        settings,
        NSBKafkaDaemonConfig(
            use_db=args.redis,
            db_address=args.redis_host,
            db_port=args.redis_port,
            db_num=args.redis_db,
        ),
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
        print("\n" + "=" * 62)
        print("NSB Kafka Phase 1 — observable end-to-end demonstration")
        print("=" * 62)

        _stage(args, 1, "Infrastructure and payload")
        print(f"  Kafka broker:      {settings.bootstrap_servers}")
        print(f"  Topic namespace:   {topic_prefix}")
        print(
            "  Payload mode:      "
            + ("Redis reference" if args.redis else "bytes stored in Kafka")
        )
        print(f"  Original payload:  {len(payload):,} bytes")
        print(f"  Original SHA-256:  {payload_digest}")
        if args.redis:
            print(
                f"  Redis target:      {args.redis_host}:{args.redis_port} "
                f"database {args.redis_db}"
            )

        _stage(args, 2, "Configuration daemon and clients")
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
        print("  INIT:              application and simulator configured")
        print("  PING:              both clients reached the Kafka daemon")
        print(
            "  Storage config:    "
            + (
                "Redis offloading enabled"
                if app.cfg.use_db
                else "inline Kafka payloads"
            )
        )

        _stage(args, 3, "Application publishes ingress")
        request_key = app.send(
            app_id,
            payload,
            partition_key=partition_key,
        )
        if args.redis:
            stored_request = app.db.peek(request_key)
            if stored_request != payload:
                raise RuntimeError("Redis did not contain the ingress payload")
            print(f"  Redis key created: {request_key}")
            print(f"  Redis bytes:       {len(stored_request):,}")
            print("  Kafka carries:     metadata + Redis key")
        else:
            print("  Kafka carries:     metadata + payload bytes")
        print(f"  Partition key:     {partition_key}")

        _stage(args, 4, "Simulator consumes ingress")
        fetched = simulator.fetch(timeout=15)
        if fetched is None:
            raise RuntimeError("simulator did not receive the ingress message")
        if fetched.payload != payload:
            raise RuntimeError("simulator received a corrupted payload")
        print("  Route:             application -> simulator")
        print(f"  Received bytes:    {len(fetched.payload):,}")
        print(f"  Received SHA-256:  {_digest(fetched.payload)}")
        print(f"  Partition key:     {fetched.partition_key}")
        print(f"  Message ID:        {fetched.message_id}")
        if args.redis:
            if simulator.db.peek(request_key) is not None:
                raise RuntimeError("Redis ingress key was not checked out")
            print("  Redis cleanup:     ingress key removed after checkout")

        _stage(args, 5, "Simulator publishes egress")
        response_key = simulator.post(
            fetched.src_id,
            fetched.dest_id,
            fetched.payload,
            partition_key=fetched.partition_key,
            message_id=fetched.message_id,
        )
        if args.redis:
            stored_response = simulator.db.peek(response_key)
            if stored_response != payload:
                raise RuntimeError("Redis did not contain the egress payload")
            print(f"  Redis key created: {response_key}")
            print(f"  Redis bytes:       {len(stored_response):,}")
            print("  Kafka carries:     metadata + Redis key")
            if args.step:
                input("  Redis egress key is live; inspect it, then press Enter... ")
        else:
            print("  Kafka carries:     metadata + payload bytes")

        received = app.receive(timeout=15)
        if received is None:
            raise RuntimeError("application did not receive the egress message")
        if received.payload != payload:
            raise RuntimeError("application received a corrupted payload")
        if received.partition_key != fetched.partition_key:
            raise RuntimeError("partition key changed during the round trip")
        if received.message_id != fetched.message_id:
            raise RuntimeError("message ID changed during the round trip")
        print("  Route:             simulator -> application")
        if args.redis:
            if app.db.peek(response_key) is not None:
                raise RuntimeError("Redis egress key was not checked out")
            print("  Redis cleanup:     egress key removed after checkout")

        _stage(args, 6, "Verification result")
        print(f"  Final bytes:       {len(received.payload):,}")
        print(f"  Final SHA-256:     {_digest(received.payload)}")
        print("  Payload match:     yes")
        print("  Partition match:   yes")
        print("  Message ID match:  yes")
        if args.redis:
            remaining_keys = app.db.r.dbsize()
            if remaining_keys:
                raise RuntimeError(
                    f"Redis database {args.redis_db} still has {remaining_keys} key(s)"
                )
            print("  Redis keys left:   0")
        print("\nRESULT: PASS — the complete Phase 1 round trip is visible.\n")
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
    payload_group = parser.add_mutually_exclusive_group()
    payload_group.add_argument("--payload", help="UTF-8 payload text")
    payload_group.add_argument(
        "--payload-size",
        type=int,
        help="generate a deterministic payload of this many bytes",
    )
    parser.add_argument("--redis", action="store_true")
    parser.add_argument("--redis-host", default="localhost")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-db", type=int, default=13)
    parser.add_argument(
        "--step",
        action="store_true",
        help="pause between stages for a live presentation",
    )
    args = parser.parse_args()

    # Keep the meeting output focused on the assertions printed by this script.
    logging.basicConfig(level=logging.WARNING, force=True)
    run_demo(args)


if __name__ == "__main__":
    main()
