"""Concerned user address registry and Kafka consumer for dynamic filtering."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from collector.config import KafkaConfig
from collector.metrics import MetricsRegistry

logger = logging.getLogger(__name__)

_ETH_ADDR_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")


@dataclass(frozen=True)
class AddressUpdate:
    """Parsed mutation from the hl_user_addresses Kafka topic."""

    action: str  # "add", "remove", or "replace"
    addresses: list[str]  # Normalized lowercase 0x... addresses
    version: int | None = None  # Millisecond timestamp for dropping late/stale messages


def normalize_address(raw: object) -> str | None:
    """Validate and lowercase an EVM/Hyperliquid 0x wallet address."""
    if not isinstance(raw, str):
        return None
    addr = raw.strip()
    if not _ETH_ADDR_RE.match(addr):
        return None
    return addr.lower()


def _parse_version(raw: object) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw.strip())
    return None


def parse_address_message(
    key: bytes | None, value: bytes | None
) -> AddressUpdate | None:
    """Parse a Kafka message from hl_user_addresses.

    Primary production format:
      key:   "0x..." (lowercase address)
      value: {"version": 1765874939000, "action": "add" | "remove", "user_addr": "0x..."}

    Also supports:
      - Kafka tombstone (value is None or empty) with 0x address in key -> remove
      - Plain 0x address string in value -> add
      - JSON list of addresses ["0x...", ...] -> add
      - Alternative JSON keys ("address"/"user", "addresses"/"users"/"user_addrs",
        "op"/"type", "delete"/"unsubscribe", "replace"/"snapshot").
    """
    key_addr = normalize_address(key.decode("utf-8", errors="ignore")) if key else None

    # Compacted-topic tombstone.
    if value is None or not value.strip():
        if key_addr:
            return AddressUpdate(action="remove", addresses=[key_addr], version=None)
        return None

    try:
        text = value.decode("utf-8").strip()
    except UnicodeDecodeError:
        return None

    # Plain 0x address string.
    plain = normalize_address(text)
    if plain is not None:
        return AddressUpdate(action="add", addresses=[plain], version=None)

    try:
        obj = json.loads(text)
    except ValueError:
        return None

    # JSON list of addresses.
    if isinstance(obj, list):
        addrs = [a for item in obj if (a := normalize_address(item)) is not None]
        return AddressUpdate(action="add", addresses=addrs, version=None) if addrs else None

    if isinstance(obj, str):
        addr = normalize_address(obj)
        return AddressUpdate(action="add", addresses=[addr], version=None) if addr else None

    if not isinstance(obj, dict):
        return None

    raw_action = obj.get("action") or obj.get("op") or obj.get("type") or "add"
    if not isinstance(raw_action, str):
        return None
    action_norm = raw_action.strip().lower()
    if action_norm in ("add", "upsert", "subscribe", "insert"):
        action = "add"
    elif action_norm in ("remove", "delete", "del", "unsubscribe"):
        action = "remove"
    elif action_norm in ("replace", "snapshot", "set", "reset"):
        action = "replace"
    else:
        return None

    version = _parse_version(obj.get("version"))

    addrs: list[str] = []
    for single_key in ("user_addr", "address", "user"):
        if single_key in obj:
            norm = normalize_address(obj[single_key])
            if norm:
                addrs.append(norm)
    for list_key in ("user_addrs", "addresses", "users"):
        raw_list = obj.get(list_key)
        if isinstance(raw_list, list):
            for item in raw_list:
                norm = normalize_address(item)
                if norm:
                    addrs.append(norm)

    if not addrs and key_addr:
        addrs.append(key_addr)

    # Allow empty list only for "replace" (clears watched set).
    if not addrs and action != "replace":
        return None

    return AddressUpdate(action=action, addresses=addrs, version=version)


class AddressSnapshotProvider(Protocol):
    """Read-only view of the currently watched address set for tailers."""

    def snapshot(self) -> frozenset[str]: ...


class WatchedAddressStore:
    """Thread-safe watched user address set with per-address version guard and disk persistence."""

    def __init__(self, checkpoint_dir: str | Path, filename: str = "watched_users.json") -> None:
        self._dir = Path(checkpoint_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._path = self._dir / filename
        self._lock = threading.Lock()
        self._mutable: set[str] = set()
        self._addresses: frozenset[str] = frozenset()
        self._versions: dict[str, int] = {}
        self._offsets: dict[int, int] = {}
        self._load()

    def snapshot(self) -> frozenset[str]:
        """Return immutable snapshot of lowercase addresses without locking."""
        return self._addresses

    def saved_offsets(self) -> dict[int, int]:
        with self._lock:
            return dict(self._offsets)

    def version_for(self, address: str) -> int | None:
        with self._lock:
            return self._versions.get(address.lower())

    def count(self) -> int:
        return len(self._addresses)

    def apply_update(
        self,
        action: str,
        addresses: list[str],
        version: int | None = None,
        partition: int | None = None,
        next_offset: int | None = None,
        persist: bool = True,
    ) -> tuple[bool, int]:
        """Apply an add/remove/replace mutation respecting per-address version timestamps.

        Returns (set_changed, stale_dropped_count).
        """
        with self._lock:
            changed = False
            stale_dropped = 0

            if action == "add":
                for addr in addresses:
                    if version is not None:
                        prev_ver = self._versions.get(addr)
                        if prev_ver is not None and version < prev_ver:
                            stale_dropped += 1
                            continue
                        self._versions[addr] = version
                    if addr not in self._mutable:
                        self._mutable.add(addr)
                        changed = True
            elif action == "remove":
                for addr in addresses:
                    if version is not None:
                        prev_ver = self._versions.get(addr)
                        if prev_ver is not None and version < prev_ver:
                            stale_dropped += 1
                            continue
                        self._versions[addr] = version
                    if addr in self._mutable:
                        self._mutable.discard(addr)
                        changed = True
            elif action == "replace":
                new_set = set(addresses)
                changed = new_set != self._mutable
                self._mutable = new_set
                if version is not None:
                    for addr in addresses:
                        prev_ver = self._versions.get(addr)
                        if prev_ver is None or version >= prev_ver:
                            self._versions[addr] = version
            else:
                raise ValueError(f"Unknown address action: {action!r}")

            if changed:
                self._addresses = frozenset(self._mutable)
            if partition is not None and next_offset is not None:
                self._offsets[partition] = next_offset
            if persist:
                self._save_locked()
            return changed, stale_dropped

    def record_offset(self, partition: int, next_offset: int, persist: bool = False) -> None:
        with self._lock:
            self._offsets[partition] = next_offset
            if persist:
                self._save_locked()

    def persist(self) -> None:
        with self._lock:
            self._save_locked()

    def _load(self) -> None:
        if not self._path.exists():
            return
        with self._path.open("r", encoding="utf-8") as fh:
            data = json.load(fh)
        raw_addrs = data.get("addresses", [])
        loaded = {a for item in raw_addrs if (a := normalize_address(item)) is not None}
        raw_versions = data.get("versions", {})
        versions: dict[str, int] = {}
        if isinstance(raw_versions, dict):
            for k, v in raw_versions.items():
                addr = normalize_address(k)
                ver = _parse_version(v)
                if addr is not None and ver is not None:
                    versions[addr] = ver
        raw_offsets = data.get("offsets", {})
        offsets = {int(k): int(v) for k, v in raw_offsets.items()}
        self._mutable = loaded
        self._addresses = frozenset(loaded)
        self._versions = versions
        self._offsets = offsets
        logger.info(
            "Loaded %d watched user address(es) and %d version(s) from %s (offsets=%s)",
            len(self._addresses),
            len(self._versions),
            self._path,
            self._offsets,
        )

    def _save_locked(self) -> None:
        tmp = self._dir / f".{self._path.name}.tmp.{os.getpid()}"
        payload = {
            "addresses": sorted(self._mutable),
            "versions": {k: v for k, v in sorted(self._versions.items())},
            "offsets": {str(p): off for p, off in sorted(self._offsets.items())},
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._path)


class KafkaAddressConsumer:
    """Consumes concerned user addresses from Kafka using direct partition assignment.

    Uses direct assign() (no committed Kafka consumer group) paired with local atomic
    WatchedAddressStore persistence so the collector:
      1. Bootstraps the full address set up to high watermark before tailers start.
      2. Works seamlessly with both compacted and time-retained Kafka topics.
      3. Leaves zero orphaned consumer groups in Kafka on restarts.
    """

    def __init__(
        self,
        kafka_config: KafkaConfig,
        topic: str,
        store: WatchedAddressStore,
        metrics: MetricsRegistry,
        stop_event: threading.Event,
        bootstrap_timeout_seconds: float = 60.0,
        poll_timeout_seconds: float = 0.5,
        metadata_refresh_seconds: float = 60.0,
    ) -> None:
        self._kafka_config = kafka_config
        self._topic = topic
        self._store = store
        self._metrics = metrics
        self._stop_event = stop_event
        self._bootstrap_timeout_seconds = bootstrap_timeout_seconds
        self._poll_timeout_seconds = poll_timeout_seconds
        self._metadata_refresh_seconds = metadata_refresh_seconds
        self._consumer = None
        self._assigned_partitions: set[int] = set()

    def _build_consumer(self):
        from confluent_kafka import Consumer

        return Consumer(self._kafka_config.to_librdkafka_consumer_dict())

    def bootstrap(self) -> None:
        """Assign all partitions and catch up to current high watermarks before tailers start."""
        from confluent_kafka import KafkaError

        self._consumer = self._build_consumer()
        target_highs = self._assign_all_partitions()

        saved = self._store.saved_offsets()
        pending: dict[int, int] = {
            p: high
            for p, high in target_highs.items()
            if high > 0 and saved.get(p, 0) < high
        }

        deadline = time.monotonic() + self._bootstrap_timeout_seconds
        processed = 0
        while pending and not self._stop_event.is_set():
            if time.monotonic() > deadline:
                logger.warning(
                    "Address consumer bootstrap timed out after %.1fs with %d pending partition(s); "
                    "proceeding with %d watched user(s) while continuing catch-up in background",
                    self._bootstrap_timeout_seconds,
                    len(pending),
                    self._store.count(),
                )
                break

            msg = self._consumer.poll(timeout=min(0.25, self._poll_timeout_seconds))
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    pending.pop(msg.partition(), None)
                else:
                    logger.error("Address consumer bootstrap Kafka error: %s", msg.error())
                continue

            self._handle_message(msg, persist=False)
            processed += 1
            p = msg.partition()
            next_off = msg.offset() + 1
            if p in pending and next_off >= pending[p]:
                pending.pop(p, None)

        self._store.persist()
        self._metrics.set_watched_users_count(self._store.count())
        logger.info(
            "Address consumer bootstrap complete: topic=%s processed=%d watched_users=%d",
            self._topic,
            processed,
            self._store.count(),
        )

    def run(self) -> None:
        """Continuously consume live address updates until stop_event is set."""
        from confluent_kafka import KafkaError

        if self._consumer is None:
            self.bootstrap()

        assert self._consumer is not None
        last_refresh = time.monotonic()
        dirty = False
        last_persist = time.monotonic()

        try:
            while not self._stop_event.is_set():
                msg = self._consumer.poll(timeout=self._poll_timeout_seconds)
                now = time.monotonic()

                if msg is not None:
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.error("Address consumer Kafka error: %s", msg.error())
                    else:
                        self._handle_message(msg, persist=False)
                        dirty = True

                if dirty and (msg is None or (now - last_persist) >= 1.0):
                    self._store.persist()
                    dirty = False
                    last_persist = now

                if (now - last_refresh) >= self._metadata_refresh_seconds:
                    self._maybe_assign_new_partitions()
                    last_refresh = now
        finally:
            if dirty:
                self._store.persist()
            self.close()

    def close(self) -> None:
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:  # noqa: BLE001
                pass
            self._consumer = None

    def _assign_all_partitions(self) -> dict[int, int]:
        from confluent_kafka import TopicPartition

        assert self._consumer is not None
        md = self._consumer.list_topics(topic=self._topic, timeout=10.0)
        topic_md = md.topics.get(self._topic)
        if topic_md is None or topic_md.error is not None:
            err = topic_md.error if topic_md is not None else "topic not found"
            raise RuntimeError(
                f"Failed to fetch metadata for address topic {self._topic!r}: {err}"
            )

        saved = self._store.saved_offsets()
        assignments: list[TopicPartition] = []
        target_highs: dict[int, int] = {}

        for pid in sorted(topic_md.partitions.keys()):
            low, high = self._consumer.get_watermark_offsets(
                TopicPartition(self._topic, pid), timeout=10.0, cached=False
            )
            if pid in saved:
                start_offset = max(low, min(saved[pid], high))
            else:
                start_offset = low
            assignments.append(TopicPartition(self._topic, pid, start_offset))
            target_highs[pid] = high
            self._assigned_partitions.add(pid)

        self._consumer.assign(assignments)
        logger.info(
            "Assigned address topic %s partitions: %s",
            self._topic,
            [(tp.partition, tp.offset, target_highs[tp.partition]) for tp in assignments],
        )
        return target_highs

    def _maybe_assign_new_partitions(self) -> None:
        from confluent_kafka import TopicPartition

        assert self._consumer is not None
        try:
            md = self._consumer.list_topics(topic=self._topic, timeout=5.0)
            topic_md = md.topics.get(self._topic)
            if topic_md is None or topic_md.error is not None:
                return
            current_pids = set(topic_md.partitions.keys())
            new_pids = sorted(current_pids - self._assigned_partitions)
            if not new_pids:
                return

            existing = self._consumer.position(
                [TopicPartition(self._topic, p) for p in sorted(self._assigned_partitions)]
            )
            for pid in new_pids:
                low, _ = self._consumer.get_watermark_offsets(
                    TopicPartition(self._topic, pid), timeout=5.0, cached=False
                )
                existing.append(TopicPartition(self._topic, pid, low))
                self._assigned_partitions.add(pid)
            self._consumer.assign(existing)
            logger.info("Assigned newly discovered partitions on %s: %s", self._topic, new_pids)
        except Exception:  # noqa: BLE001
            logger.exception("Failed refreshing metadata for address topic %s", self._topic)

    def _handle_message(self, msg, persist: bool) -> None:
        parsed = parse_address_message(msg.key(), msg.value())
        next_offset = msg.offset() + 1
        partition = msg.partition()

        if parsed is None:
            self._store.record_offset(partition, next_offset, persist=persist)
            self._metrics.inc_address_parse_error()
            logger.warning(
                "Ignoring malformed address message: topic=%s partition=%d offset=%d",
                self._topic,
                partition,
                msg.offset(),
            )
            return

        changed, stale_dropped = self._store.apply_update(
            action=parsed.action,
            addresses=parsed.addresses,
            version=parsed.version,
            partition=partition,
            next_offset=next_offset,
            persist=persist,
        )
        if stale_dropped > 0:
            self._metrics.inc_address_stale_dropped(stale_dropped)
            logger.info(
                "Dropped %d stale address update(s): action=%s version=%s partition=%d offset=%d",
                stale_dropped,
                parsed.action,
                parsed.version,
                partition,
                msg.offset(),
            )
        self._metrics.inc_address_update(parsed.action)
        self._metrics.set_watched_users_count(self._store.count())
        if changed:
            logger.info(
                "Updated watched users: action=%s count=%d version=%s total_watched=%d partition=%d offset=%d",
                parsed.action,
                len(parsed.addresses),
                parsed.version,
                self._store.count(),
                partition,
                msg.offset(),
            )
