"""Kafka publisher abstraction backed by confluent-kafka (per-event, keyed by user)."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import Protocol

from collector.config import KafkaConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class EventMessage:
    """Single user-level event payload queued for Kafka delivery."""

    topic: str
    stream: str
    user: str  # Lowercase 0x... address used as Kafka partition key
    block_number: int
    block_time: str | None
    event_index: int
    payload: bytes
    block_start_offset: int
    block_end_offset: int
    is_last_in_block: bool


@dataclass
class BatchPublishResult:
    """Ordered delivery outcome for a batch of EventMessages."""

    acked_count: int
    first_error: str | None = None
    oversized_index: int | None = None


class EventPublisher(Protocol):
    """Interface for publishing a batch of ordered per-event messages."""

    def publish_batch(self, messages: list[EventMessage]) -> BatchPublishResult: ...

    def close(self) -> None: ...


class ConfluentKafkaPublisher:
    """Thread-safe Kafka publisher wrapping confluent_kafka.Producer.

    Each message is produced with `key = msg.user.encode("utf-8")` so Kafka's
    consistent-hash partitioner routes all events for the same user address
    to the same partition in strict chronological order.
    """

    def __init__(self, kafka_config: KafkaConfig) -> None:
        from confluent_kafka import Producer  # Lazy import so unit tests run without librdkafka

        self._config = kafka_config
        self._lock = threading.Lock()
        self._producer = Producer(kafka_config.to_librdkafka_dict())

    def publish_batch(self, messages: list[EventMessage]) -> BatchPublishResult:
        if not messages:
            return BatchPublishResult(acked_count=0)

        from confluent_kafka import KafkaError, KafkaException

        outcomes: list[tuple[bool, str | None]] = [
            (False, "delivery callback not invoked")
        ] * len(messages)

        with self._lock:
            enqueued = 0
            for idx, msg in enumerate(messages):
                if len(msg.payload) > self._config.message_max_bytes:
                    logger.error(
                        "Event message exceeds message.max.bytes (%d > %d): "
                        "stream=%s block=%d user=%s event_index=%d",
                        len(msg.payload),
                        self._config.message_max_bytes,
                        msg.stream,
                        msg.block_number,
                        msg.user,
                        msg.event_index,
                    )
                    if enqueued > 0:
                        self._producer.flush(
                            timeout=self._config.delivery_timeout_ms / 1000.0
                        )
                        acked = _contiguous_acked(outcomes[:enqueued])
                        if acked < enqueued:
                            return BatchPublishResult(
                                acked_count=acked,
                                first_error=outcomes[acked][1],
                            )
                    return BatchPublishResult(
                        acked_count=enqueued,
                        first_error=(
                            f"payload size {len(msg.payload)} exceeds message.max.bytes "
                            f"{self._config.message_max_bytes}"
                        ),
                        oversized_index=idx,
                    )

                headers = [
                    ("stream", msg.stream.encode("utf-8")),
                    ("user", msg.user.encode("utf-8")),
                    ("block_number", str(msg.block_number).encode("utf-8")),
                    ("event_index", str(msg.event_index).encode("utf-8")),
                ]
                if msg.block_time:
                    headers.append(("block_time", msg.block_time.encode("utf-8")))

                def _make_cb(slot: int):
                    def _cb(err, _kafka_msg) -> None:
                        if err is not None:
                            outcomes[slot] = (False, str(err))
                        else:
                            outcomes[slot] = (True, None)

                    return _cb

                while True:
                    try:
                        self._producer.produce(
                            topic=msg.topic,
                            key=msg.user.encode("utf-8"),
                            value=msg.payload,
                            headers=headers,
                            on_delivery=_make_cb(idx),
                        )
                        enqueued += 1
                        break
                    except BufferError:
                        self._producer.poll(0.1)
                    except KafkaException as exc:
                        err_obj = exc.args[0] if exc.args else None
                        if (
                            err_obj is not None
                            and err_obj.code() == KafkaError.MSG_SIZE_TOO_LARGE
                        ):
                            if enqueued > 0:
                                self._producer.flush(
                                    timeout=self._config.delivery_timeout_ms / 1000.0
                                )
                                acked = _contiguous_acked(outcomes[:enqueued])
                                if acked < enqueued:
                                    return BatchPublishResult(
                                        acked_count=acked,
                                        first_error=outcomes[acked][1],
                                    )
                            return BatchPublishResult(
                                acked_count=enqueued,
                                first_error=str(exc),
                                oversized_index=idx,
                            )
                        outcomes[idx] = (False, str(exc))
                        break

                if outcomes[idx][1] is not None and not outcomes[idx][0] and enqueued <= idx:
                    break

            remaining = self._producer.flush(
                timeout=self._config.delivery_timeout_ms / 1000.0
            )
            if remaining > 0:
                logger.warning(
                    "Kafka flush timed out with %d message(s) still in flight", remaining
                )

        acked = _contiguous_acked(outcomes[:enqueued])
        if acked < len(messages):
            first_err = (
                outcomes[acked][1]
                if acked < len(outcomes)
                else "unknown delivery failure"
            )
            return BatchPublishResult(acked_count=acked, first_error=first_err)
        return BatchPublishResult(acked_count=len(messages))

    def close(self) -> None:
        with self._lock:
            self._producer.flush(timeout=10.0)


def _contiguous_acked(outcomes: list[tuple[bool, str | None]]) -> int:
    count = 0
    for ok, _ in outcomes:
        if not ok:
            break
        count += 1
    return count
