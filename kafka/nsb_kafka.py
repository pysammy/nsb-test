"""Kafka communication interface for NSB Python clients.

The transport deliberately accepts and returns serialized ``nsbm`` messages so
it can be used by the existing unified NSB client without duplicating message
handling. Kafka supplies durable routing; protobuf remains the wire format.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from dataclasses import dataclass
from typing import Any

from google.protobuf.message import DecodeError

import proto.nsb_pb2 as nsb_pb2

_TOPIC_PART_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _topic_part(value: str, label: str) -> str:
    if not value or not _TOPIC_PART_RE.fullmatch(value):
        raise ValueError(
            f"{label} must contain only letters, digits, '.', '_' or '-': {value!r}"
        )
    return value


def config_request_topic(prefix: str = "nsb") -> str:
    return f"{_topic_part(prefix, 'topic_prefix')}.config.request"


def config_response_topic(client_id: str, prefix: str = "nsb") -> str:
    return (
        f"{_topic_part(prefix, 'topic_prefix')}.config.response."
        f"{_topic_part(client_id, 'client_id')}"
    )


def ingress_topic(prefix: str = "nsb") -> str:
    return f"{_topic_part(prefix, 'topic_prefix')}.ingress"


def egress_topic(dest_id: str, prefix: str = "nsb") -> str:
    return (
        f"{_topic_part(prefix, 'topic_prefix')}.egress."
        f"{_topic_part(dest_id, 'dest_id')}"
    )


def dlq_topic(prefix: str = "nsb") -> str:
    return f"{_topic_part(prefix, 'topic_prefix')}.dlq"


@dataclass(frozen=True)
class KafkaSettings:
    """Connection, topic, and polling settings shared by clients and daemon."""

    bootstrap_servers: str = "localhost:9092"
    topic_prefix: str = "nsb"
    consumer_group: str | None = None
    request_timeout: float = 10.0
    poll_interval: float = 0.1

    def __post_init__(self) -> None:
        if not self.bootstrap_servers:
            raise ValueError("bootstrap_servers cannot be empty")
        _topic_part(self.topic_prefix, "topic_prefix")
        if self.request_timeout <= 0:
            raise ValueError("request_timeout must be greater than zero")
        if self.poll_interval <= 0:
            raise ValueError("poll_interval must be greater than zero")

    @property
    def config_request(self) -> str:
        return config_request_topic(self.topic_prefix)

    def config_response(self, client_id: str) -> str:
        return config_response_topic(client_id, self.topic_prefix)

    @property
    def ingress(self) -> str:
        return ingress_topic(self.topic_prefix)

    def egress(self, dest_id: str) -> str:
        return egress_topic(dest_id, self.topic_prefix)

    @property
    def dlq(self) -> str:
        return dlq_topic(self.topic_prefix)

def _kafka_types() -> tuple[type[Any], type[Any], type[Any]]:
    try:
        from confluent_kafka import Consumer, KafkaError, Producer
    except ImportError as exc:  # pragma: no cover - depends on local environment
        raise RuntimeError(
            "Kafka support requires confluent-kafka; install kafka/requirements.txt"
        ) from exc
    return Producer, Consumer, KafkaError


def _producer_config(settings: KafkaSettings) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "nsb-python",
        # Keep normal output presentation-friendly while retaining errors.
        "log_level": 3,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": max(1, int(settings.request_timeout * 1000)),
    }


def _consumer_config(settings: KafkaSettings, group_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.bootstrap_servers,
        "group.id": group_id,
        "log_level": 3,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    }


class KafkaInterface:
    """Role-aware Kafka transport implementing NSB control and data channels.

    ``app`` producers publish to the shared ingress topic and consume their own
    egress topic. The one system-wide ``sim`` consumer reads ingress and posts to
    the destination application's egress topic.
    """

    def __init__(
        self,
        settings: KafkaSettings,
        client_id: str,
        role: str = "app",
    ) -> None:
        if role not in {"app", "sim"}:
            raise ValueError("role must be 'app' or 'sim'")
        _topic_part(client_id, "client_id")

        self.settings = settings
        self.client_id = client_id
        self.role = role
        self.logger = logging.getLogger(f"KafkaInterface({role}:{client_id})")
        self._closed = False
        self._lock = threading.Lock()
        self._pending_records: dict[int, tuple[Any, Any]] = {}

        Producer, Consumer, self._KafkaError = _kafka_types()
        self._producer = Producer(_producer_config(settings))
        group_namespace = settings.consumer_group or settings.topic_prefix
        ctrl_group = f"{group_namespace}.{role}.{client_id}"
        if role == "sim":
            # SYSTEM_WIDE simulators must share one group so an ingress record is
            # handed to exactly one simulator process during a restart/overlap.
            data_group = f"{group_namespace}.sim.system"
        else:
            data_group = f"{group_namespace}.app.{client_id}"
        self._ctrl_consumer = Consumer(
            _consumer_config(settings, f"{ctrl_group}.ctrl")
        )
        self._data_consumer = Consumer(
            _consumer_config(settings, f"{data_group}.data")
        )
        self._ctrl_consumer.subscribe([settings.config_response(client_id)])
        data_topic = (
            settings.egress(client_id) if role == "app" else settings.ingress
        )
        self._data_consumer.subscribe([data_topic])

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("Kafka interface is closed")

    def _publish(
        self,
        topic: str,
        payload: bytes,
        *,
        key: str | bytes | None = None,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> None:
        self._ensure_open()
        delivered = threading.Event()
        delivery_error: list[Any] = []

        def on_delivery(error: Any, _message: Any) -> None:
            if error is not None:
                delivery_error.append(error)
            delivered.set()

        with self._lock:
            self._producer.produce(
                topic,
                value=payload,
                key=key,
                headers=headers,
                on_delivery=on_delivery,
            )
            deadline = time.monotonic() + self.settings.request_timeout
            while not delivered.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Kafka delivery to {topic} timed out")
                self._producer.poll(min(self.settings.poll_interval, remaining))
        if delivery_error:
            raise RuntimeError(f"Kafka delivery to {topic} failed: {delivery_error[0]}")

    def _to_dlq(self, record: Any, reason: str) -> None:
        key = record.key() if callable(getattr(record, "key", None)) else None
        headers = [
            ("nsb-error", reason.encode("utf-8", errors="replace")),
            ("nsb-source-topic", record.topic().encode()),
            ("nsb-source-partition", str(record.partition()).encode()),
            ("nsb-source-offset", str(record.offset()).encode()),
        ]
        self._publish(self.settings.dlq, record.value() or b"", key=key, headers=headers)

    def _commit_pending(self, consumer: Any) -> None:
        pending = self._pending_records.pop(id(consumer), None)
        if pending is not None:
            pending_consumer, record = pending
            pending_consumer.commit(message=record, asynchronous=False)

    def _receive(self, consumer: Any, timeout: float | None) -> bytes | None:
        self._ensure_open()
        # Asking for the next record acknowledges that the previous record was
        # handed off successfully. A crash before this point leaves the offset
        # uncommitted, so Kafka can redeliver it after a restart.
        self._commit_pending(consumer)
        timeout = self.settings.request_timeout if timeout is None else timeout
        if timeout < 0:
            raise ValueError("timeout cannot be negative")
        deadline = time.monotonic() + timeout

        first_poll = True
        while True:
            remaining = deadline - time.monotonic()
            if remaining < 0 and not first_poll:
                return None
            poll_timeout = 0 if timeout == 0 else min(
                self.settings.poll_interval, max(0, remaining)
            )
            record = consumer.poll(poll_timeout)
            first_poll = False
            if record is None:
                if timeout == 0 or time.monotonic() >= deadline:
                    return None
                continue
            if record.error():
                transient_codes = {
                    self._KafkaError._PARTITION_EOF,
                    self._KafkaError.UNKNOWN_TOPIC_OR_PART,
                }
                if record.error().code() in transient_codes:
                    continue
                raise RuntimeError(f"Kafka consume failed: {record.error()}")

            payload = record.value() or b""
            try:
                message = nsb_pb2.nsbm()
                message.ParseFromString(payload)
                if not message.HasField("manifest"):
                    raise DecodeError("NSB manifest is missing")
            except (DecodeError, ValueError) as exc:
                self.logger.warning("Sending malformed record to DLQ: %s", exc)
                self._to_dlq(record, str(exc))
                consumer.commit(message=record, asynchronous=False)
                continue

            # Defer the commit until the next receive or a clean close. This
            # closes the crash window between parsing and returning to callers.
            self._pending_records[id(consumer)] = (consumer, record)
            return payload

    def send_ctrl(self, message: bytes) -> None:
        """Publish INIT/PING/EXIT to the daemon configuration topic."""
        self._ensure_open()
        parsed = nsb_pb2.nsbm()
        try:
            parsed.ParseFromString(message)
            if not parsed.intro.identifier:
                parsed.intro.identifier = self.client_id
            message = parsed.SerializeToString()
        except DecodeError as exc:
            raise ValueError("control message is not a valid nsbm protobuf") from exc
        self._publish(self.settings.config_request, message, key=self.client_id)

    def recv_ctrl(self, timeout: float | None = None) -> bytes | None:
        return self._receive(self._ctrl_consumer, timeout)

    def send_data(
        self,
        message: bytes,
        dest_id: str | None = None,
        partition_key: str | bytes | None = None,
    ) -> None:
        """Publish app data to ingress or simulator data to destination egress."""
        if self.role == "app":
            topic = self.settings.ingress
            key = partition_key if partition_key is not None else self.client_id
        else:
            if not dest_id:
                raise ValueError("simulator send_data requires dest_id")
            topic = self.settings.egress(dest_id)
            key = partition_key if partition_key is not None else dest_id
        self._publish(topic, message, key=key)

    def recv_data(self, timeout: float | None = None) -> bytes | None:
        return self._receive(self._data_consumer, timeout)

    def _shutdown(self, *, commit_pending: bool) -> None:
        if self._closed:
            return
        self._closed = True
        if commit_pending:
            for consumer, _record in list(self._pending_records.values()):
                self._commit_pending(consumer)
        else:
            self._pending_records.clear()
        for consumer in (self._ctrl_consumer, self._data_consumer):
            try:
                consumer.close()
            except Exception:  # pragma: no cover - best-effort shutdown
                self.logger.exception("Failed to close Kafka consumer")
        remaining = self._producer.flush(self.settings.request_timeout)
        if remaining:
            self.logger.warning("%d Kafka message(s) remained during shutdown", remaining)

    def close(self) -> None:
        """Cleanly close and acknowledge records already handed to the caller."""
        self._shutdown(commit_pending=True)

    def abort(self) -> None:
        """Close without committing handed-off records, simulating a crash."""
        self._shutdown(commit_pending=False)

    # Compatibility with the other NSB communication implementations.
    _close = close

    def __enter__(self) -> "KafkaInterface":
        self._ensure_open()
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        if exc_type is None:
            self.close()
        else:
            self.abort()


__all__ = [
    "KafkaInterface",
    "KafkaSettings",
]
