"""Hourly block-batched file tailer with crash/restart recovery, filtering, and rollover."""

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
from typing import BinaryIO

from collector.addresses import AddressSnapshotProvider
from collector.checkpoint import CheckpointStore, StreamCheckpoint
from collector.config import CollectorConfig, StreamConfig
from collector.filtering import extract_matched_events
from collector.metrics import MetricsRegistry
from collector.publisher import EventMessage, EventPublisher

logger = logging.getLogger(__name__)

_DATE_DIR_RE = re.compile(r"^\d{8}$")
_HOUR_FILE_RE = re.compile(r"^\d{1,2}$")
_ISO_FRAC_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$"
)
_RECOVER_PREFIX_MARKERS = (b'{"local_time":', b'{"block_time":', b'{"block_number":')


@dataclass(frozen=True, order=True)
class HourlyFileKey:
    """Numeric sort key for HyperCore hourly files ({YYYYMMDD}/{H})."""

    date_int: int
    hour_int: int
    rel_file: str

    @property
    def date_str(self) -> str:
        return self.rel_file.split("/", 1)[0]

    @property
    def hour_str(self) -> str:
        return self.rel_file.split("/", 1)[1]


def list_hourly_files(hourly_root: Path) -> list[HourlyFileKey]:
    """Return all HyperCore hourly files under hourly_root sorted chronologically."""
    if not hourly_root.is_dir():
        return []

    found: list[HourlyFileKey] = []
    try:
        date_entries = list(hourly_root.iterdir())
    except OSError:
        return []

    for date_dir in date_entries:
        if not _DATE_DIR_RE.match(date_dir.name) or not date_dir.is_dir():
            continue
        date_int = int(date_dir.name)
        try:
            hour_entries = list(date_dir.iterdir())
        except OSError:
            continue
        for hour_file in hour_entries:
            if not _HOUR_FILE_RE.match(hour_file.name) or not hour_file.is_file():
                continue
            hour_int = int(hour_file.name)
            if 0 <= hour_int <= 23:
                found.append(
                    HourlyFileKey(
                        date_int=date_int,
                        hour_int=hour_int,
                        rel_file=f"{date_dir.name}/{hour_file.name}",
                    )
                )

    found.sort()
    return found


def parse_rel_file_key(rel_file: str) -> HourlyFileKey | None:
    """Parse 'YYYYMMDD/H' into an HourlyFileKey."""
    parts = rel_file.split("/")
    if len(parts) != 2:
        return None
    date_part, hour_part = parts
    if not _DATE_DIR_RE.match(date_part) or not _HOUR_FILE_RE.match(hour_part):
        return None
    hour_int = int(hour_part)
    if not (0 <= hour_int <= 23):
        return None
    return HourlyFileKey(date_int=int(date_part), hour_int=hour_int, rel_file=rel_file)


def parse_hl_timestamp(value: object) -> float | None:
    """Parse HyperCore block_time into UTC Unix seconds (supports nanosecond ISO strings)."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) / 1000.0 if value > 1e12 else float(value)
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None

    m = _ISO_FRAC_RE.match(text)
    if m:
        base, frac, tz = m.groups()
        frac_us = f".{frac[:6].ljust(6, '0')}" if frac else ""
        tz_norm = "+00:00" if (tz is None or tz == "Z") else tz
        try:
            dt = datetime.fromisoformat(f"{base}{frac_us}{tz_norm}")
            return dt.timestamp()
        except ValueError:
            return None

    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def parse_block_line(
    raw_line: bytes,
) -> tuple[bytes, dict[str, object], int, str | None] | None:
    """Parse a complete line from a --batch-by-block file.

    Returns (clean_json_bytes, block_obj, block_number, block_time_str) or None if unparseable.
    Attempts to recover a valid trailing block JSON object if a hard node crash left a
    corrupted prefix on the same line before the restarted node appended a valid block.
    """
    stripped = raw_line.rstrip(b"\r\n")
    if not stripped:
        return None

    candidates = [stripped]
    for marker in _RECOVER_PREFIX_MARKERS:
        marker_pos = stripped.find(marker, 1)
        if marker_pos > 0:
            candidates.append(stripped[marker_pos:])
            break

    for candidate in candidates:
        try:
            obj = json.loads(candidate)
        except (ValueError, UnicodeDecodeError):
            continue
        if not isinstance(obj, dict):
            continue
        block_number = obj.get("block_number")
        if not isinstance(block_number, int) or isinstance(block_number, bool):
            continue
        block_time = obj.get("block_time")
        block_time_str = str(block_time) if block_time is not None else None
        return candidate, obj, block_number, block_time_str

    return None


def peek_last_block_number(path: Path, max_tail_bytes: int = 1024 * 1024) -> int | None:
    """Inspect the end of an hourly file to find its last valid block_number in O(1)."""
    try:
        size = path.stat().st_size
        if size == 0:
            return None
        read_len = min(size, max_tail_bytes)
        with path.open("rb") as fh:
            fh.seek(size - read_len)
            chunk = fh.read(read_len)
    except OSError:
        return None

    lines = chunk.splitlines()
    for line in reversed(lines):
        parsed = parse_block_line(line)
        if parsed is not None:
            return parsed[2]
    return None


class StreamTailer:
    """Tails one HyperCore --batch-by-block stream, filters by user, and publishes to Kafka."""

    def __init__(
        self,
        stream_cfg: StreamConfig,
        collector_cfg: CollectorConfig,
        checkpoint_store: CheckpointStore,
        publisher: EventPublisher,
        metrics: MetricsRegistry,
        address_provider: AddressSnapshotProvider | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        self.stream_cfg = stream_cfg
        self.cfg = collector_cfg
        self.checkpoint_store = checkpoint_store
        self.publisher = publisher
        self.metrics = metrics
        self.address_provider = address_provider
        self.stop_event = stop_event or threading.Event()

        self.hourly_root = Path(collector_cfg.data_dir) / stream_cfg.subdir / "hourly"
        self.checkpoint = checkpoint_store.load(stream_cfg.name) or StreamCheckpoint(
            stream=stream_cfg.name
        )

        self._fh: BinaryIO | None = None
        self._current_key: HourlyFileKey | None = None
        self._rollover_detected_at: float | None = None
        self._retry_backoff = collector_cfg.retry_backoff_seconds
        self._last_block_ts: float | None = parse_hl_timestamp(
            self.checkpoint.last_block_time
        )
        self._waiting_for_first_file = False
        self._checkpoint_dirty = False
        self._last_checkpoint_save = time.monotonic()

    def run(self) -> None:
        """Run the tail loop until stop_event is set."""
        self.metrics.set_alive(self.stream_cfg.name, True)
        logger.info(
            "Starting stream tailer: stream=%s root=%s topic=%s filter=%s start_mode=%s checkpoint=%s",
            self.stream_cfg.name,
            self.hourly_root,
            self.stream_cfg.topic,
            self.address_provider is not None,
            self.cfg.start_mode,
            self.checkpoint,
        )
        try:
            self._initialize_cursor()
            while not self.stop_event.is_set():
                progressed = self.step()
                if not progressed:
                    self._flush_dirty_checkpoint(force=False)
                    self.stop_event.wait(self.cfg.poll_interval_seconds)
        except Exception:
            logger.exception("Fatal error in stream tailer stream=%s", self.stream_cfg.name)
            raise
        finally:
            self._flush_dirty_checkpoint(force=True)
            self._close_file()
            self.metrics.set_alive(self.stream_cfg.name, False)
            logger.info(
                "Stopped stream tailer: stream=%s checkpoint=%s",
                self.stream_cfg.name,
                self.checkpoint,
            )

    def _initialize_cursor(self) -> None:
        """Open the starting hourly file based on saved checkpoint or start_mode."""
        if self.checkpoint.rel_file:
            saved_key = parse_rel_file_key(self.checkpoint.rel_file)
            if saved_key is not None:
                candidate_path = self.hourly_root / saved_key.rel_file
                if candidate_path.is_file():
                    st = candidate_path.stat()
                    inode_ok = (
                        self.checkpoint.inode is None
                        or st.st_ino == self.checkpoint.inode
                    )
                    if inode_ok and st.st_size >= self.checkpoint.byte_offset:
                        self._open_file(saved_key, offset=self.checkpoint.byte_offset)
                        logger.info(
                            "Resumed stream=%s at file=%s offset=%d last_block=%s",
                            self.stream_cfg.name,
                            saved_key.rel_file,
                            self.checkpoint.byte_offset,
                            self.checkpoint.last_block_number,
                        )
                        return

            logger.warning(
                "Checkpoint file missing or replaced for stream=%s (saved=%s offset=%d last_block=%s); "
                "recovering by block_number",
                self.stream_cfg.name,
                self.checkpoint.rel_file,
                self.checkpoint.byte_offset,
                self.checkpoint.last_block_number,
            )
            self._recover_by_block_number()
            return

        files = list_hourly_files(self.hourly_root)
        if not files:
            self._waiting_for_first_file = True
            logger.info(
                "No hourly files yet for stream=%s under %s; waiting for node output",
                self.stream_cfg.name,
                self.hourly_root,
            )
            return

        if self.cfg.start_mode == "earliest":
            target = files[0]
            self._open_file(target, offset=0)
            self._save_checkpoint(target, offset=0)
            logger.info(
                "Initialized stream=%s in earliest mode at %s offset=0",
                self.stream_cfg.name,
                target.rel_file,
            )
        else:
            target = files[-1]
            target_path = self.hourly_root / target.rel_file
            eof_offset = target_path.stat().st_size
            last_block = peek_last_block_number(target_path)
            if last_block is not None:
                self.checkpoint.last_block_number = last_block
            self._open_file(target, offset=eof_offset)
            self._save_checkpoint(target, offset=eof_offset)
            logger.info(
                "Initialized stream=%s in latest mode at %s offset=%d last_block=%s",
                self.stream_cfg.name,
                target.rel_file,
                eof_offset,
                self.checkpoint.last_block_number,
            )

    def _recover_by_block_number(self) -> None:
        """Find the earliest hourly file containing blocks > last_block_number."""
        files = list_hourly_files(self.hourly_root)
        if not files:
            self._waiting_for_first_file = True
            return

        last_block = self.checkpoint.last_block_number
        if last_block is None:
            target = files[-1] if self.cfg.start_mode == "latest" else files[0]
            offset = (
                (self.hourly_root / target.rel_file).stat().st_size
                if self.cfg.start_mode == "latest"
                else 0
            )
            self._open_file(target, offset=offset)
            self._save_checkpoint(target, offset=offset)
            return

        for fkey in files:
            fpath = self.hourly_root / fkey.rel_file
            tail_block = peek_last_block_number(fpath)
            if tail_block is not None and tail_block <= last_block:
                logger.info(
                    "Recovery fast-skip stream=%s file=%s (tail_block=%d <= last_block=%d)",
                    self.stream_cfg.name,
                    fkey.rel_file,
                    tail_block,
                    last_block,
                )
                continue
            self._open_file(fkey, offset=0)
            self._save_checkpoint(fkey, offset=0)
            logger.info(
                "Recovery positioned stream=%s at file=%s offset=0 (last_block=%d)",
                self.stream_cfg.name,
                fkey.rel_file,
                last_block,
            )
            return

        newest = files[-1]
        eof_offset = (self.hourly_root / newest.rel_file).stat().st_size
        self._open_file(newest, offset=eof_offset)
        self._save_checkpoint(newest, offset=eof_offset)
        logger.info(
            "Recovery found all existing files <= last_block=%d for stream=%s; waiting at %s EOF",
            last_block,
            self.stream_cfg.name,
            newest.rel_file,
        )

    def step(self) -> bool:
        """Execute one poll/read/filter/publish/rollover cycle. Returns True if work was done."""
        if self._fh is None or self._current_key is None:
            files = list_hourly_files(self.hourly_root)
            if not files:
                return False
            target = files[0] if self._waiting_for_first_file else files[-1]
            self._waiting_for_first_file = False
            self._open_file(target, offset=0)
            self._save_checkpoint(target, offset=0)
            logger.info(
                "Opened newly appeared file for stream=%s: %s offset=0",
                self.stream_cfg.name,
                target.rel_file,
            )

        assert self._fh is not None and self._current_key is not None

        current_path = self.hourly_root / self._current_key.rel_file
        if not current_path.is_file():
            logger.warning(
                "Active file disappeared (likely pruned): stream=%s file=%s; recovering",
                self.stream_cfg.name,
                self._current_key.rel_file,
            )
            self._close_file()
            self._recover_by_block_number()
            return True

        progressed = self._drain_and_publish_batch()
        if progressed:
            self._rollover_detected_at = None
            return True

        return self._maybe_rollover()

    def _drain_and_publish_batch(self) -> bool:
        assert self._fh is not None and self._current_key is not None

        watched_users = (
            self.address_provider.snapshot()
            if self.address_provider is not None
            else None
        )

        batch: list[EventMessage] = []
        batch_bytes = 0

        # Cursor progress for leading skipped/filtered lines (before batch[0]).
        leading_skip_offset: int | None = None
        leading_skip_block: int | None = None
        leading_skip_time: str | None = None

        # Cursor progress for trailing skipped/filtered lines (after batch[-1]).
        trailing_skip_offset: int | None = None
        trailing_skip_block: int | None = None
        trailing_skip_time: str | None = None

        effective_last_block = self.checkpoint.last_block_number
        effective_last_ts = self._last_block_ts
        effective_last_time_str = self.checkpoint.last_block_time
        any_read = False

        # Bound total scanned lines per tick so filtering 0-match blocks stays responsive to shutdown.
        max_scan_lines = max(self.cfg.batch_max_messages * 5, 1000)
        scanned_lines = 0

        while (
            len(batch) < self.cfg.batch_max_messages
            and batch_bytes < self.cfg.batch_max_bytes
            and scanned_lines < max_scan_lines
        ):
            line_start = self._fh.tell()
            raw_line = self._fh.readline()
            if not raw_line:
                break

            if not raw_line.endswith(b"\n"):
                self._fh.seek(line_start)
                break

            any_read = True
            scanned_lines += 1
            line_end = self._fh.tell()

            parsed = parse_block_line(raw_line)
            if parsed is None:
                self.metrics.inc_parse_error(self.stream_cfg.name)
                snippet = raw_line[:160].decode("utf-8", errors="replace").strip()
                logger.error(
                    "Skipping malformed JSON line: stream=%s file=%s offset=%d len=%d snippet=%r",
                    self.stream_cfg.name,
                    self._current_key.rel_file,
                    line_start,
                    len(raw_line),
                    snippet,
                )
                if not batch:
                    leading_skip_offset = line_end
                else:
                    trailing_skip_offset = line_end
                continue

            _clean_bytes, block_obj, block_number, block_time_str = parsed

            if effective_last_block is not None and block_number <= effective_last_block:
                self.metrics.inc_duplicate(self.stream_cfg.name)
                logger.debug(
                    "Skipping duplicate block: stream=%s block=%d <= last_block=%d file=%s",
                    self.stream_cfg.name,
                    block_number,
                    effective_last_block,
                    self._current_key.rel_file,
                )
                if not batch:
                    leading_skip_offset = line_end
                else:
                    trailing_skip_offset = line_end
                continue

            block_ts = parse_hl_timestamp(block_time_str)
            if (
                effective_last_ts is not None
                and block_ts is not None
                and (block_ts - effective_last_ts) > self.cfg.gap_warn_seconds
            ):
                gap_s = block_ts - effective_last_ts
                self.metrics.inc_gap(self.stream_cfg.name)
                logger.warning(
                    "Detected block_time gap: stream=%s gap=%.2fs prev_block=%s curr_block=%d "
                    "prev_time=%s curr_time=%s",
                    self.stream_cfg.name,
                    gap_s,
                    effective_last_block,
                    block_number,
                    effective_last_time_str,
                    block_time_str,
                )

            # Unpack block into individual per-user Kafka event messages.
            matched_events = extract_matched_events(
                self.stream_cfg.name, block_obj, watched_users
            )
            if not matched_events:
                self.metrics.record_filtered_out(
                    self.stream_cfg.name, block_number, block_ts
                )
                effective_last_block = block_number
                if block_ts is not None:
                    effective_last_ts = block_ts
                if block_time_str is not None:
                    effective_last_time_str = block_time_str
                if not batch:
                    leading_skip_offset = line_end
                    leading_skip_block = block_number
                    leading_skip_time = block_time_str
                else:
                    trailing_skip_offset = line_end
                    trailing_skip_block = block_number
                    trailing_skip_time = block_time_str
                continue

            # Always keep all events of a block in the same batch so block checkpoints stay atomic.
            last_idx = len(matched_events) - 1
            for ev_idx, matched in enumerate(matched_events):
                batch.append(
                    EventMessage(
                        topic=self.stream_cfg.topic,
                        stream=self.stream_cfg.name,
                        user=matched.user,
                        block_number=block_number,
                        block_time=block_time_str,
                        event_index=ev_idx,
                        payload=matched.payload,
                        block_start_offset=line_start,
                        block_end_offset=line_end,
                        is_last_in_block=(ev_idx == last_idx),
                    )
                )
                batch_bytes += len(matched.payload)

            effective_last_block = block_number
            if block_ts is not None:
                effective_last_ts = block_ts
            if block_time_str is not None:
                effective_last_time_str = block_time_str
            trailing_skip_offset = None
            trailing_skip_block = None
            trailing_skip_time = None

        if not batch:
            if leading_skip_offset is not None:
                self.checkpoint.byte_offset = leading_skip_offset
                if leading_skip_block is not None:
                    self.checkpoint.last_block_number = leading_skip_block
                if leading_skip_time is not None:
                    self.checkpoint.last_block_time = leading_skip_time
                    ts = parse_hl_timestamp(leading_skip_time)
                    if ts is not None:
                        self._last_block_ts = ts
                self._checkpoint_dirty = True
                self._flush_dirty_checkpoint(force=False)
            return any_read

        result = self.publisher.publish_batch(batch)

        if result.acked_count > 0:
            for msg in batch[: result.acked_count]:
                msg_ts = parse_hl_timestamp(msg.block_time)
                self.metrics.record_published(
                    stream=self.stream_cfg.name,
                    payload_bytes=len(msg.payload),
                    block_number=msg.block_number,
                    block_timestamp=msg_ts,
                    events_matched=1,
                )

            # Advance checkpoint only to the last block whose events were 100% acked.
            last_complete_msg: EventMessage | None = None
            for msg in reversed(batch[: result.acked_count]):
                if msg.is_last_in_block:
                    last_complete_msg = msg
                    break

            if last_complete_msg is not None:
                final_block = last_complete_msg.block_number
                final_time = last_complete_msg.block_time
                new_offset = last_complete_msg.block_end_offset

                if result.acked_count == len(batch) and trailing_skip_offset is not None:
                    new_offset = trailing_skip_offset
                    if trailing_skip_block is not None:
                        final_block = trailing_skip_block
                    if trailing_skip_time is not None:
                        final_time = trailing_skip_time

                self.checkpoint.last_block_number = final_block
                self.checkpoint.last_block_time = final_time
                final_ts = parse_hl_timestamp(final_time)
                if final_ts is not None:
                    self._last_block_ts = final_ts
                self._save_checkpoint(self._current_key, offset=new_offset)
            elif leading_skip_offset is not None:
                if leading_skip_block is not None:
                    self.checkpoint.last_block_number = leading_skip_block
                if leading_skip_time is not None:
                    self.checkpoint.last_block_time = leading_skip_time
                    ts = parse_hl_timestamp(leading_skip_time)
                    if ts is not None:
                        self._last_block_ts = ts
                self._save_checkpoint(self._current_key, offset=leading_skip_offset)
        elif leading_skip_offset is not None:
            if leading_skip_block is not None:
                self.checkpoint.last_block_number = leading_skip_block
            if leading_skip_time is not None:
                self.checkpoint.last_block_time = leading_skip_time
                ts = parse_hl_timestamp(leading_skip_time)
                if ts is not None:
                    self._last_block_ts = ts
            self._save_checkpoint(self._current_key, offset=leading_skip_offset)

        if result.acked_count < len(batch):
            failed_msg = batch[result.acked_count]
            self.metrics.inc_delivery_error(self.stream_cfg.name)

            if result.oversized_index == result.acked_count:
                logger.error(
                    "Oversized event blocked delivery (increase KAFKA_MESSAGE_MAX_BYTES and broker "
                    "message.max.bytes): stream=%s block=%d user=%s bytes=%d err=%s",
                    self.stream_cfg.name,
                    failed_msg.block_number,
                    failed_msg.user,
                    len(failed_msg.payload),
                    result.first_error,
                )
            else:
                logger.error(
                    "Kafka publish failed: stream=%s block=%d user=%s event_index=%d offset=%d err=%s; "
                    "rewinding block and retrying in %.1fs",
                    self.stream_cfg.name,
                    failed_msg.block_number,
                    failed_msg.user,
                    failed_msg.event_index,
                    failed_msg.block_start_offset,
                    result.first_error,
                    self._retry_backoff,
                )

            # Rewind to the start of the incomplete block so no events in that block are dropped.
            self._fh.seek(failed_msg.block_start_offset)
            self.stop_event.wait(self._retry_backoff)
            self._retry_backoff = min(
                self._retry_backoff * 2.0, self.cfg.retry_max_backoff_seconds
            )
            return True

        self._retry_backoff = self.cfg.retry_backoff_seconds
        return True

    def _maybe_rollover(self) -> bool:
        assert self._current_key is not None

        files = list_hourly_files(self.hourly_root)
        newer = [f for f in files if f > self._current_key]
        if not newer:
            self._rollover_detected_at = None
            return False

        now = time.monotonic()
        if self._rollover_detected_at is None:
            self._rollover_detected_at = now
            return False

        if (now - self._rollover_detected_at) < self.cfg.rollover_grace_seconds:
            return False

        next_key = newer[0]
        old_rel = self._current_key.rel_file
        self._open_file(next_key, offset=0)
        self._save_checkpoint(next_key, offset=0)
        self._rollover_detected_at = None
        self.metrics.inc_rollover(self.stream_cfg.name)
        logger.info(
            "Rolled over stream=%s from %s -> %s",
            self.stream_cfg.name,
            old_rel,
            next_key.rel_file,
        )
        return True

    def _open_file(self, key: HourlyFileKey, offset: int) -> None:
        self._close_file()
        path = self.hourly_root / key.rel_file
        fh = path.open("rb")
        if offset > 0:
            fh.seek(offset)
        self._fh = fh
        self._current_key = key
        self.metrics.set_current_file(self.stream_cfg.name, key.rel_file)

    def close(self) -> None:
        self._flush_dirty_checkpoint(force=True)
        self._close_file()

    def _close_file(self) -> None:
        if self._fh is not None:
            try:
                self._fh.close()
            except OSError:
                pass
            self._fh = None

    def _flush_dirty_checkpoint(self, force: bool) -> None:
        if not self._checkpoint_dirty or self._current_key is None:
            return
        if not force and (
            time.monotonic() - self._last_checkpoint_save
            < self.cfg.checkpoint_save_interval_seconds
        ):
            return
        self._save_checkpoint(self._current_key, offset=self.checkpoint.byte_offset)

    def _save_checkpoint(self, key: HourlyFileKey, offset: int) -> None:
        path = self.hourly_root / key.rel_file
        try:
            inode = os.stat(path).st_ino
        except OSError:
            inode = self.checkpoint.inode
        self.checkpoint.rel_file = key.rel_file
        self.checkpoint.inode = inode
        self.checkpoint.byte_offset = offset
        self.checkpoint_store.save(self.checkpoint)
        self._checkpoint_dirty = False
        self._last_checkpoint_save = time.monotonic()
