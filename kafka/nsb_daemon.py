"""Configuration daemon for the NSB Kafka backend."""

from __future__ import annotations

import argparse
import logging
import signal
import threading
import time
from dataclasses import dataclass
from typing import Any

from google.protobuf.message import DecodeError

import proto.nsb_pb2 as nsb_pb2

try:
    from .nsb_kafka import (
        KafkaSettings,
        _consumer_config,
        _kafka_types,
        _producer_config,
    )
except ImportError:  # Allows ``python kafka/nsb_daemon.py`` from the repo root.
    from nsb_kafka import (  # type: ignore[no-redef]
        KafkaSettings,
        _consumer_config,
        _kafka_types,
        _producer_config,
    )

logger = logging.getLogger("NSBKafkaDaemon")


@dataclass(frozen=True)
class NSBKafkaDaemonConfig:
    sys_mode: int = 0
    sim_mode: int = 0
    use_db: bool = False
    db_address: str = "localhost"
    db_port: int = 6379
    db_num: int = 0

    def __post_init__(self) -> None:
        if self.sys_mode not in (0, 1):
            raise ValueError("sys_mode must be 0 (PULL) or 1 (PUSH)")
        if self.sim_mode != 0:
            raise ValueError("Kafka Phase 1 supports only SYSTEM_WIDE mode (0)")
        if self.use_db and (not self.db_address or self.db_port <= 0):
            raise ValueError("valid Redis address and port are required")
        if self.db_num < 0:
            raise ValueError("Redis database number cannot be negative")


class NSBKafkaDaemon:
    """Serve NSB INIT and PING requests over Kafka."""

    def __init__(
        self,
        settings: KafkaSettings,
        config: NSBKafkaDaemonConfig,
    ) -> None:
        self.settings = settings
        self.config = config
        Producer, Consumer, self._KafkaError = _kafka_types()
        self._producer = Producer(_producer_config(settings))
        group_id = settings.consumer_group or f"{settings.topic_prefix}.daemon.config"
        self._consumer = Consumer(_consumer_config(settings, group_id))
        self._consumer.subscribe([settings.config_request])
        self._running = False
        self._closed = False
        self._lock = threading.Lock()

    def _publish(
        self,
        topic: str,
        payload: bytes,
        *,
        key: str | bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        delivered = threading.Event()
        errors: list[Any] = []

        def callback(error: Any, _message: Any) -> None:
            if error is not None:
                errors.append(error)
            delivered.set()

        with self._lock:
            self._producer.produce(
                topic,
                value=payload,
                key=key,
                headers=headers,
                on_delivery=callback,
            )
            if not delivered.wait(0):
                deadline = time.monotonic() + self.settings.request_timeout
                while not delivered.is_set():
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(f"Kafka delivery to {topic} timed out")
                    self._producer.poll(min(self.settings.poll_interval, remaining))
        if errors:
            raise RuntimeError(f"Kafka delivery to {topic} failed: {errors[0]}")

    def _send_dlq(self, record: Any, reason: str) -> None:
        headers = [
            ("nsb-error", reason.encode("utf-8", errors="replace")),
            ("nsb-source-topic", record.topic().encode()),
            ("nsb-source-partition", str(record.partition()).encode()),
            ("nsb-source-offset", str(record.offset()).encode()),
        ]
        self._publish(
            self.settings.dlq,
            record.value() or b"",
            key=record.key(),
            headers=headers,
        )

    def _response(self, request: nsb_pb2.nsbm) -> nsb_pb2.nsbm | None:
        operation = request.manifest.op
        if operation == nsb_pb2.nsbm.Manifest.Operation.EXIT:
            return None

        response = nsb_pb2.nsbm()
        response.manifest.op = operation
        response.manifest.og = nsb_pb2.nsbm.Manifest.Originator.DAEMON
        response.manifest.code = nsb_pb2.nsbm.Manifest.OpCode.SUCCESS

        if operation == nsb_pb2.nsbm.Manifest.Operation.INIT:
            response.config.sys_mode = self.config.sys_mode
            response.config.sim_mode = self.config.sim_mode
            response.config.use_db = self.config.use_db
            if self.config.use_db:
                response.config.db_address = self.config.db_address
                response.config.db_port = self.config.db_port
                response.config.db_num = self.config.db_num
        elif operation != nsb_pb2.nsbm.Manifest.Operation.PING:
            raise ValueError(f"unsupported control operation: {operation}")
        return response

    def process_once(self, timeout: float | None = None) -> bool:
        """Process at most one request; useful for service loops and tests."""
        if self._closed:
            raise RuntimeError("Kafka daemon is closed")
        poll_timeout = self.settings.poll_interval if timeout is None else timeout
        record = self._consumer.poll(poll_timeout)
        if record is None:
            return False
        if record.error():
            transient_codes = {
                self._KafkaError._PARTITION_EOF,
                self._KafkaError.UNKNOWN_TOPIC_OR_PART,
            }
            if record.error().code() in transient_codes:
                return False
            raise RuntimeError(f"Kafka consume failed: {record.error()}")

        try:
            request = nsb_pb2.nsbm()
            request.ParseFromString(record.value() or b"")
            if not request.HasField("manifest"):
                raise DecodeError("NSB manifest is missing")
            client_id = request.intro.identifier
            if not client_id:
                raise ValueError("control request has no client identifier")
            response = self._response(request)
            if response is not None:
                self._publish(
                    self.settings.config_response(client_id),
                    response.SerializeToString(),
                    key=client_id,
                )
        except (DecodeError, ValueError) as exc:
            logger.warning("Sending malformed control request to DLQ: %s", exc)
            self._send_dlq(record, str(exc))

        # Commit only after response/DLQ publication completes successfully.
        self._consumer.commit(message=record, asynchronous=False)
        return True

    def start(self) -> None:
        self._running = True
        logger.info("Listening for requests on %s", self.settings.config_request)
        try:
            while self._running:
                self.process_once(self.settings.poll_interval)
        finally:
            self.close()

    def stop(self) -> None:
        self._running = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._running = False
        self._consumer.close()
        remaining = self._producer.flush(self.settings.request_timeout)
        if remaining:
            logger.warning("%d Kafka message(s) remained during shutdown", remaining)

    def __enter__(self) -> "NSBKafkaDaemon":
        if self._closed:
            raise RuntimeError("Kafka daemon is closed")
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="NSB Kafka configuration daemon")
    parser.add_argument("--broker-host", default="localhost")
    parser.add_argument("--broker-port", type=int, default=9092)
    parser.add_argument("--topic-prefix", default="nsb")
    parser.add_argument("--mode", type=int, choices=(0, 1), default=0)
    parser.add_argument(
        "--redis", action="store_true", help="offload payloads to Redis"
    )
    parser.add_argument("--redis-host", default="localhost")
    parser.add_argument("--redis-port", type=int, default=6379)
    parser.add_argument("--redis-db", type=int, default=0)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s\t%(name)s\t%(levelname)s\t%(message)s",
    )
    settings = KafkaSettings(
        bootstrap_servers=f"{args.broker_host}:{args.broker_port}",
        topic_prefix=args.topic_prefix,
    )
    config = NSBKafkaDaemonConfig(
        sys_mode=args.mode,
        sim_mode=0,
        use_db=args.redis,
        db_address=args.redis_host,
        db_port=args.redis_port,
        db_num=args.redis_db,
    )
    daemon = NSBKafkaDaemon(settings, config)

    def request_stop(_signum: int, _frame: Any) -> None:
        daemon.stop()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    daemon.start()


if __name__ == "__main__":
    main()


__all__ = ["NSBKafkaDaemon", "NSBKafkaDaemonConfig", "main"]
