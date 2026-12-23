"""Unit tests for the HyperCore Kafka collector."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from collector.addresses import (
    AddressUpdate,
    WatchedAddressStore,
    normalize_address,
    parse_address_message,
)
from collector.checkpoint import CheckpointStore, StreamCheckpoint
from collector.config import (
    CollectorConfig,
    DEFAULT_TOPIC_CONCERNED_USERS,
    DEFAULT_TOPIC_FILLS,
    DEFAULT_TOPIC_MISC_EVENTS,
    DEFAULT_TOPIC_ORDER_STATUSES,
    StreamConfig,
    load_config_from_env,
    validate_runtime_config,
)
from collector.filtering import extract_matched_events
from collector.inspect_topic import build_parser, compute_fetch_range
from collector.metrics import MetricsRegistry
from collector.publisher import BatchPublishResult, EventMessage
from collector.tailer import (
    StreamTailer,
    list_hourly_files,
    parse_block_line,
    parse_hl_timestamp,
    peek_last_block_number,
)

USER_A = "0x1111111111111111111111111111111111111111"
USER_B = "0x2222222222222222222222222222222222222222"
USER_C = "0x3333333333333333333333333333333333333333"


def make_block_line(
    block_number: int,
    block_time: str = "2026-12-15T07:00:00.123456789",
    events: list[object] | None = None,
) -> bytes:
    obj = {
        "local_time": "2026-12-15T07:00:00.200000000",
        "block_time": block_time,
        "block_number": block_number,
        "events": events if events is not None else [[USER_A, {"coin": "BTC", "sz": "1.0"}]],
    }
    return (json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")


class FakePublisher:
    """In-memory per-event publisher with configurable failure injection."""

    def __init__(self) -> None:
        self.published: list[EventMessage] = []
        self.fail_on_block: int | None = None
        self.fail_on_event_index: int | None = None
        self.fail_once: bool = True

    def publish_batch(self, messages: list[EventMessage]) -> BatchPublishResult:
        acked = 0
        for msg in messages:
            block_match = (
                self.fail_on_block is not None and msg.block_number == self.fail_on_block
            )
            idx_match = (
                self.fail_on_event_index is None
                or msg.event_index == self.fail_on_event_index
            )
            if block_match and idx_match:
                if self.fail_once:
                    self.fail_on_block = None
                    self.fail_on_event_index = None
                return BatchPublishResult(
                    acked_count=acked,
                    first_error=f"injected failure on block {msg.block_number} idx {msg.event_index}",
                )
            self.published.append(msg)
            acked += 1
        return BatchPublishResult(acked_count=acked)

    def close(self) -> None:
        pass


class CollectorUnitTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self._tmpdir.name)
        self.data_dir = self.root / "data"
        self.cp_dir = self.root / "checkpoints"
        self.stream_cfg = StreamConfig(
            name="fills",
            subdir="node_fills_by_block",
            topic=DEFAULT_TOPIC_FILLS,
        )
        self.hourly_root = self.data_dir / self.stream_cfg.subdir / "hourly"
        self.hourly_root.mkdir(parents=True)

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _make_tailer(
        self,
        publisher: FakePublisher,
        start_mode: str = "earliest",
        rollover_grace_seconds: float = 0.05,
        gap_warn_seconds: float = 15.0,
        batch_max_messages: int = 500,
        stream_cfg: StreamConfig | None = None,
        address_store: WatchedAddressStore | None = None,
        checkpoint_save_interval_seconds: float = 5.0,
    ) -> tuple[StreamTailer, MetricsRegistry, CheckpointStore]:
        scfg = stream_cfg or self.stream_cfg
        (self.data_dir / scfg.subdir / "hourly").mkdir(parents=True, exist_ok=True)
        cfg = CollectorConfig(
            data_dir=str(self.data_dir),
            checkpoint_dir=str(self.cp_dir),
            start_mode=start_mode,
            filter_enabled=address_store is not None,
            poll_interval_seconds=0.01,
            rollover_grace_seconds=rollover_grace_seconds,
            checkpoint_save_interval_seconds=checkpoint_save_interval_seconds,
            batch_max_messages=batch_max_messages,
            gap_warn_seconds=gap_warn_seconds,
            retry_backoff_seconds=0.01,
            retry_max_backoff_seconds=0.05,
            streams=(scfg,),
        )
        store = CheckpointStore(self.cp_dir)
        registry = MetricsRegistry([scfg.name])
        tailer = StreamTailer(
            stream_cfg=scfg,
            collector_cfg=cfg,
            checkpoint_store=store,
            publisher=publisher,
            metrics=registry,
            address_provider=address_store,
            stop_event=threading.Event(),
        )
        tailer._initialize_cursor()
        self.addCleanup(tailer.close)
        return tailer, registry, store

    def _write_hour(
        self,
        date_str: str,
        hour_str: str,
        data: bytes,
        append: bool = False,
        subdir: str | None = None,
    ) -> Path:
        root = (
            self.data_dir / subdir / "hourly"
            if subdir is not None
            else self.hourly_root
        )
        day_dir = root / date_str
        day_dir.mkdir(parents=True, exist_ok=True)
        path = day_dir / hour_str
        mode = "ab" if append else "wb"
        with path.open(mode) as fh:
            fh.write(data)
        return path

    def test_hourly_files_numeric_sorting_across_days(self) -> None:
        for date_str, hours in [
            ("20261215", ["0", "2", "10", "23", "9"]),
            ("20261216", ["0", "1", "11"]),
        ]:
            for h in hours:
                self._write_hour(date_str, h, b"")

        (self.hourly_root / "not_a_date").mkdir()
        (self.hourly_root / "20261215" / "25").write_bytes(b"")
        (self.hourly_root / "20261215" / "notes.txt").write_bytes(b"")

        keys = list_hourly_files(self.hourly_root)
        self.assertEqual(
            [k.rel_file for k in keys],
            [
                "20261215/0",
                "20261215/2",
                "20261215/9",
                "20261215/10",
                "20261215/23",
                "20261216/0",
                "20261216/1",
                "20261216/11",
            ],
        )

    def test_parse_hl_timestamp_nanoseconds_and_zulu(self) -> None:
        ts1 = parse_hl_timestamp("2026-12-15T07:00:00.123456789")
        ts2 = parse_hl_timestamp("2026-12-15T07:00:00.123456Z")
        self.assertIsNotNone(ts1)
        self.assertIsNotNone(ts2)
        self.assertAlmostEqual(ts1, ts2, places=6)

        ts_ms = parse_hl_timestamp(1797318000000)
        self.assertAlmostEqual(ts_ms, 1797318000.0, places=3)

    def test_partial_line_waits_until_newline(self) -> None:
        full_line = make_block_line(100)
        part1, part2 = full_line[:25], full_line[25:]
        self._write_hour("20261215", "7", part1)

        pub = FakePublisher()
        tailer, _, store = self._make_tailer(pub, start_mode="earliest")

        self.assertFalse(tailer.step())
        self.assertEqual(pub.published, [])
        self.assertEqual(store.load("fills").byte_offset, 0)

        self._write_hour("20261215", "7", part2, append=True)
        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [100])
        self.assertEqual(pub.published[0].user, USER_A)
        self.assertEqual(store.load("fills").byte_offset, len(full_line))
        self.assertEqual(store.load("fills").last_block_number, 100)

    def test_corrupted_prefix_recovery_and_malformed_line_skip(self) -> None:
        good_after_crash = make_block_line(201)
        crashed_plus_good = b'{"local_time":"2026-12-15T07:00:00","events":[' + good_after_crash
        pure_garbage = b"not-json-at-all\n"
        next_good = make_block_line(202)

        self._write_hour("20261215", "7", crashed_plus_good + pure_garbage + next_good)

        pub = FakePublisher()
        tailer, registry, _ = self._make_tailer(pub, start_mode="earliest")
        self.assertTrue(tailer.step())

        self.assertEqual([m.block_number for m in pub.published], [201, 202])
        self.assertEqual(registry.snapshot()["fills"].parse_errors, 1)

    def test_duplicate_block_numbers_skipped_on_replay(self) -> None:
        data = (
            make_block_line(300)
            + make_block_line(301)
            + make_block_line(300)
            + make_block_line(301)
            + make_block_line(302)
        )
        self._write_hour("20261215", "7", data)

        pub = FakePublisher()
        tailer, registry, store = self._make_tailer(pub, start_mode="earliest")
        self.assertTrue(tailer.step())

        self.assertEqual([m.block_number for m in pub.published], [300, 301, 302])
        self.assertEqual(registry.snapshot()["fills"].duplicates_skipped, 2)
        self.assertEqual(store.load("fills").last_block_number, 302)

    def test_block_time_gap_detected(self) -> None:
        data = (
            make_block_line(400, block_time="2026-12-15T07:00:00.000000000")
            + make_block_line(410, block_time="2026-12-15T07:00:30.000000000")
        )
        self._write_hour("20261215", "7", data)

        pub = FakePublisher()
        tailer, registry, _ = self._make_tailer(pub, start_mode="earliest", gap_warn_seconds=15.0)
        self.assertTrue(tailer.step())

        self.assertEqual([m.block_number for m in pub.published], [400, 410])
        self.assertEqual(registry.snapshot()["fills"].block_time_gaps, 1)

    def test_hourly_rollover_waits_grace_period_and_steps_sequentially(self) -> None:
        self._write_hour("20261215", "7", make_block_line(500))
        self._write_hour("20261215", "8", make_block_line(502))
        self._write_hour("20261215", "9", make_block_line(503))

        pub = FakePublisher()
        tailer, registry, store = self._make_tailer(
            pub, start_mode="earliest", rollover_grace_seconds=0.05
        )

        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [500])

        self.assertFalse(tailer.step())
        self._write_hour("20261215", "7", make_block_line(501), append=True)
        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [500, 501])
        self.assertEqual(store.load("fills").rel_file, "20261215/7")

        self.assertFalse(tailer.step())
        time.sleep(0.06)
        self.assertTrue(tailer.step())
        self.assertEqual(store.load("fills").rel_file, "20261215/8")

        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [500, 501, 502])
        self.assertFalse(tailer.step())
        time.sleep(0.06)
        self.assertTrue(tailer.step())
        self.assertEqual(store.load("fills").rel_file, "20261215/9")
        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [500, 501, 502, 503])
        self.assertEqual(registry.snapshot()["fills"].file_rollovers, 2)

    def test_checkpoint_resume_and_pruned_file_fast_skip_recovery(self) -> None:
        store = CheckpointStore(self.cp_dir)
        store.save(
            StreamCheckpoint(
                stream="fills",
                rel_file="20261213/5",
                inode=999999,
                byte_offset=12345,
                last_block_number=650,
                last_block_time="2026-12-13T05:59:59.000000000",
            )
        )

        self._write_hour("20261213", "6", make_block_line(639) + make_block_line(640))
        self._write_hour(
            "20261213",
            "7",
            make_block_line(649) + make_block_line(650) + make_block_line(651) + make_block_line(652),
        )
        self._write_hour("20261213", "8", make_block_line(653))

        self.assertEqual(peek_last_block_number(self.hourly_root / "20261213" / "6"), 640)

        pub = FakePublisher()
        tailer, registry, _ = self._make_tailer(pub, start_mode="latest", rollover_grace_seconds=0.01)

        self.assertEqual(store.load("fills").rel_file, "20261213/7")
        self.assertTrue(tailer.step())

        self.assertEqual([m.block_number for m in pub.published], [651, 652])
        self.assertEqual(registry.snapshot()["fills"].duplicates_skipped, 2)

    def test_mid_block_delivery_failure_rewinds_whole_block_and_retries(self) -> None:
        # Block 700 has 1 event, Block 701 has 3 events (fails on event_index 1), Block 702 has 1 event.
        line1 = make_block_line(700, events=[[USER_A, {"coin": "BTC", "tid": 1}]])
        line2 = make_block_line(
            701,
            events=[
                [USER_A, {"coin": "BTC", "tid": 2}],
                [USER_B, {"coin": "ETH", "tid": 3}],
                [USER_C, {"coin": "SOL", "tid": 4}],
            ],
        )
        line3 = make_block_line(702, events=[[USER_A, {"coin": "BTC", "tid": 5}]])
        self._write_hour("20261215", "7", line1 + line2 + line3)

        pub = FakePublisher()
        pub.fail_on_block = 701
        pub.fail_on_event_index = 1
        pub.fail_once = True

        tailer, registry, store = self._make_tailer(pub, start_mode="earliest")

        # First step: Block 700 fully acks; Block 701 event 0 acks, event 1 fails.
        # Checkpoint must stop at end of Block 700 (NOT advance past incomplete Block 701).
        self.assertTrue(tailer.step())
        cp = store.load("fills")
        self.assertEqual(cp.last_block_number, 700)
        self.assertEqual(cp.byte_offset, len(line1))
        self.assertEqual(registry.snapshot()["fills"].delivery_errors, 1)

        # Second step: rewinds to Block 701 start and publishes all 3 events of 701 + 702.
        self.assertTrue(tailer.step())
        cp = store.load("fills")
        self.assertEqual(cp.last_block_number, 702)
        self.assertEqual(cp.byte_offset, len(line1) + len(line2) + len(line3))
        # Verify all tids 1..5 were published (tid 2 was at-least-once re-sent on retry).
        tids = [json.loads(m.payload)["event"]["tid"] for m in pub.published]
        self.assertEqual(tids, [1, 2, 2, 3, 4, 5])

    def test_start_mode_latest_and_fresh_node_wait(self) -> None:
        self._write_hour("20261215", "7", make_block_line(800) + make_block_line(801))
        pub = FakePublisher()
        tailer, _, store = self._make_tailer(pub, start_mode="latest")
        self.assertFalse(tailer.step())
        self.assertEqual(pub.published, [])
        self.assertEqual(store.load("fills").last_block_number, 801)

        self._write_hour("20261215", "7", make_block_line(802), append=True)
        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [802])

    def test_fresh_node_wait_reads_first_file_from_offset_zero(self) -> None:
        pub = FakePublisher()
        tailer, _, _ = self._make_tailer(pub, start_mode="latest")
        self.assertFalse(tailer.step())

        self._write_hour("20261215", "8", make_block_line(900))
        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [900])

    def test_parse_address_message_formats(self) -> None:
        upper_a = USER_A.upper().replace("0X", "0x")
        self.assertEqual(normalize_address(upper_a), USER_A)
        self.assertIsNone(normalize_address("not-an-address"))

        # Primary production format: {"version": ms, "action": "add"|"remove", "user_addr": "0x..."}
        self.assertEqual(
            parse_address_message(
                USER_A.encode(),
                json.dumps({"version": 1765874939000, "action": "add", "user_addr": upper_a}).encode(),
            ),
            AddressUpdate(action="add", addresses=[USER_A], version=1765874939000),
        )
        self.assertEqual(
            parse_address_message(
                USER_A.encode(),
                json.dumps({"version": 1765874945000, "action": "remove", "user_addr": USER_A}).encode(),
            ),
            AddressUpdate(action="remove", addresses=[USER_A], version=1765874945000),
        )
        # Alternative keys
        self.assertEqual(
            parse_address_message(None, json.dumps({"action": "add", "address": upper_a}).encode()),
            AddressUpdate(action="add", addresses=[USER_A], version=None),
        )
        self.assertEqual(
            parse_address_message(None, json.dumps({"op": "delete", "users": [USER_A, USER_B]}).encode()),
            AddressUpdate(action="remove", addresses=[USER_A, USER_B], version=None),
        )
        self.assertEqual(
            parse_address_message(None, json.dumps({"action": "replace", "addresses": [USER_C]}).encode()),
            AddressUpdate(action="replace", addresses=[USER_C], version=None),
        )
        self.assertEqual(
            parse_address_message(None, json.dumps({"action": "replace", "addresses": []}).encode()),
            AddressUpdate(action="replace", addresses=[], version=None),
        )
        self.assertEqual(
            parse_address_message(USER_A.encode(), None),
            AddressUpdate(action="remove", addresses=[USER_A], version=None),
        )
        self.assertEqual(
            parse_address_message(USER_A.encode(), b""),
            AddressUpdate(action="remove", addresses=[USER_A], version=None),
        )
        self.assertEqual(
            parse_address_message(None, USER_B.encode()),
            AddressUpdate(action="add", addresses=[USER_B], version=None),
        )
        self.assertEqual(
            parse_address_message(None, json.dumps([USER_A, "invalid", USER_C]).encode()),
            AddressUpdate(action="add", addresses=[USER_A, USER_C], version=None),
        )
        self.assertIsNone(parse_address_message(None, b"garbage"))
        self.assertIsNone(parse_address_message(None, json.dumps({"action": "unknown", "address": USER_A}).encode()))

    def test_watched_address_store_persistence_and_version_dedup(self) -> None:
        store1 = WatchedAddressStore(self.cp_dir)
        self.assertEqual(store1.snapshot(), frozenset())

        # Add USER_A at version 1000, remove at version 2000.
        self.assertEqual(
            store1.apply_update("add", [USER_A], version=1000, partition=0, next_offset=10),
            (True, 0),
        )
        self.assertEqual(
            store1.apply_update("add", [USER_B], version=1000, partition=0, next_offset=11),
            (True, 0),
        )
        self.assertEqual(
            store1.apply_update("remove", [USER_A], version=2000, partition=0, next_offset=12),
            (True, 0),
        )
        self.assertEqual(store1.snapshot(), frozenset({USER_B}))

        # Late/out-of-order add for USER_A with version 1500 (< 2000) MUST be dropped!
        self.assertEqual(
            store1.apply_update("add", [USER_A], version=1500, partition=0, next_offset=13),
            (False, 1),
        )
        self.assertEqual(store1.snapshot(), frozenset({USER_B}))

        # Reload from disk simulates collector restart — versions MUST survive restart!
        store2 = WatchedAddressStore(self.cp_dir)
        self.assertEqual(store2.snapshot(), frozenset({USER_B}))
        self.assertEqual(store2.saved_offsets(), {0: 13})
        self.assertEqual(store2.version_for(USER_A), 2000)

        # Stale add (1999 < 2000) still dropped after restart!
        self.assertEqual(
            store2.apply_update("add", [USER_A], version=1999, partition=0, next_offset=14),
            (False, 1),
        )
        self.assertEqual(store2.snapshot(), frozenset({USER_B}))

        # Newer add (2500 > 2000) succeeds!
        self.assertEqual(
            store2.apply_update("add", [USER_A], version=2500, partition=0, next_offset=15),
            (True, 0),
        )
        self.assertEqual(store2.snapshot(), frozenset({USER_A, USER_B}))

        self.assertEqual(
            store2.apply_update("replace", [USER_C], version=3000, partition=0, next_offset=16),
            (True, 0),
        )
        self.assertEqual(store2.snapshot(), frozenset({USER_C}))

    def test_per_event_extraction_fills_orders_and_misc(self) -> None:
        watched = frozenset({USER_A, USER_B})

        # Fills: matches event[0] only (counterparty liquidation fill for USER_C is NOT sent to USER_A).
        fills_block = {
            "block_number": 1,
            "block_time": "2026-12-15T07:00:00",
            "local_time": "2026-12-15T07:00:00.1",
            "events": [
                [USER_A.upper().replace("0X", "0x"), {"coin": "BTC", "dir": "Close Short"}],
                [USER_C, {"coin": "BTC", "dir": "Open Short", "liquidation": {"liquidatedUser": USER_A}}],
                [USER_B, {"coin": "ETH", "dir": "Open Long"}],
            ],
        }
        matched_fills = extract_matched_events("fills", fills_block, watched)
        self.assertEqual([e.user for e in matched_fills], [USER_A, USER_B])
        fill_payload = json.loads(matched_fills[0].payload)
        self.assertEqual(fill_payload["block_number"], 1)
        self.assertEqual(fill_payload["user"], USER_A)
        self.assertEqual(fill_payload["event"]["coin"], "BTC")

        # Order statuses: 1 message per matched order event, keyed by user.
        orders_block = {
            "block_number": 2,
            "block_time": "2026-12-15T07:00:01",
            "local_time": "2026-12-15T07:00:01.1",
            "events": [
                {"user": USER_C, "status": "open", "oid": 1},
                {"user": USER_A, "status": "filled", "oid": 2},
                {"user": USER_B, "status": "canceled", "oid": 3},
            ],
        }
        matched_orders = extract_matched_events("order_statuses", orders_block, watched)
        self.assertEqual([e.user for e in matched_orders], [USER_A, USER_B])
        self.assertEqual(
            [json.loads(e.payload)["event"]["oid"] for e in matched_orders],
            [2, 3],
        )

        # Misc events:
        # - Two-party LedgerUpdate (USER_B -> USER_A) emits 2 messages (one keyed by USER_B, one by USER_A)
        # - Funding splits per matched user with only that user's deltas
        misc_block = {
            "block_number": 3,
            "block_time": "2026-12-15T07:00:02",
            "local_time": "2026-12-15T07:00:02.1",
            "events": [
                {
                    "time": "2026-12-15T07:00:02",
                    "hash": "0x1",
                    "inner": {"LedgerUpdate": {"users": [USER_B, USER_A], "delta": {"type": "internalTransfer"}}},
                },
                {
                    "time": "2026-12-15T07:00:02",
                    "hash": "0x2",
                    "inner": {"CDeposit": {"user": USER_C, "wei": "100"}},
                },
                {
                    "time": "2026-12-15T07:00:02",
                    "hash": "0x3",
                    "inner": {"CWithdrawal": {"user": USER_A, "wei": "50"}},
                },
                {
                    "time": "2026-12-15T07:00:02",
                    "hash": "0x4",
                    "inner": {
                        "Funding": {
                            "deltas": [
                                {"user": USER_C, "coin": "SOL", "funding_amount": "1.0"},
                                {"user": USER_B, "coin": "BTC", "funding_amount": "-1.0"},
                                {"user": USER_A, "coin": "ETH", "funding_amount": "2.5"},
                                {"user": USER_A, "coin": "BTC", "funding_amount": "0.5"},
                            ]
                        }
                    },
                },
            ],
        }
        matched_misc = extract_matched_events("misc_events", misc_block, watched)
        # 2 (LedgerUpdate for B & A) + 1 (CWithdrawal for A) + 2 (Funding for B & A) = 5 messages
        self.assertEqual(len(matched_misc), 5)
        self.assertEqual([e.user for e in matched_misc], [USER_B, USER_A, USER_A, USER_B, USER_A])
        funding_b = json.loads(matched_misc[3].payload)
        funding_a = json.loads(matched_misc[4].payload)
        self.assertEqual(len(funding_b["event"]["inner"]["Funding"]["deltas"]), 1)
        self.assertEqual(funding_b["event"]["inner"]["Funding"]["deltas"][0]["user"], USER_B)
        self.assertEqual(len(funding_a["event"]["inner"]["Funding"]["deltas"]), 2)
        self.assertTrue(
            all(d["user"] == USER_A for d in funding_a["event"]["inner"]["Funding"]["deltas"])
        )

    def test_tailer_publishes_one_message_per_event_keyed_by_user(self) -> None:
        addr_store = WatchedAddressStore(self.cp_dir)
        addr_store.apply_update("add", [USER_A, USER_B])

        # Block 1000: only USER_C (filtered out)
        # Block 1001: 2 matched events (USER_A and USER_B) + 1 unmatched (USER_C) -> 2 Kafka messages!
        # Block 1002: only USER_C (filtered out)
        self._write_hour(
            "20261215",
            "7",
            make_block_line(1000, events=[[USER_C, {"coin": "SOL"}]])
            + make_block_line(
                1001,
                events=[
                    [USER_C, {"coin": "SOL"}],
                    [USER_A, {"coin": "BTC", "tid": 11}],
                    [USER_B, {"coin": "ETH", "tid": 12}],
                ],
            )
            + make_block_line(1002, events=[[USER_C, {"coin": "SOL"}]]),
        )

        pub = FakePublisher()
        tailer, registry, cp_store = self._make_tailer(
            pub,
            start_mode="earliest",
            address_store=addr_store,
            checkpoint_save_interval_seconds=0.0,
        )

        self.assertTrue(tailer.step())
        self.assertEqual(len(pub.published), 2)
        self.assertEqual([m.user for m in pub.published], [USER_A, USER_B])
        self.assertEqual([m.event_index for m in pub.published], [0, 1])
        self.assertEqual([m.is_last_in_block for m in pub.published], [False, True])
        self.assertEqual(json.loads(pub.published[0].payload)["event"]["tid"], 11)
        self.assertEqual(json.loads(pub.published[1].payload)["event"]["tid"], 12)

        snap = registry.snapshot()["fills"]
        self.assertEqual(snap.messages_published, 2)
        self.assertEqual(snap.events_matched, 2)
        self.assertEqual(snap.blocks_filtered_out, 2)
        self.assertEqual(cp_store.load("fills").last_block_number, 1002)

        # Dynamically add USER_C -> next block for USER_C is emitted.
        addr_store.apply_update("add", [USER_C])
        self._write_hour(
            "20261215",
            "7",
            make_block_line(1003, events=[[USER_C, {"coin": "SOL", "tid": 13}]]),
            append=True,
        )
        self.assertTrue(tailer.step())
        self.assertEqual([m.user for m in pub.published], [USER_A, USER_B, USER_C])

    def test_tailer_failure_after_leading_filtered_blocks_preserves_cursor(self) -> None:
        addr_store = WatchedAddressStore(self.cp_dir)
        addr_store.apply_update("add", [USER_A])

        line0 = make_block_line(1100, events=[[USER_B, {"coin": "ETH"}]])
        line1 = make_block_line(1101, events=[[USER_A, {"coin": "BTC"}]])
        self._write_hour("20261215", "7", line0 + line1)

        pub = FakePublisher()
        pub.fail_on_block = 1101
        pub.fail_once = True

        tailer, _, cp_store = self._make_tailer(
            pub, start_mode="earliest", address_store=addr_store
        )

        self.assertTrue(tailer.step())
        self.assertEqual(pub.published, [])
        cp = cp_store.load("fills")
        self.assertEqual(cp.last_block_number, 1100)
        self.assertEqual(cp.byte_offset, len(line0))

        self.assertTrue(tailer.step())
        self.assertEqual([m.block_number for m in pub.published], [1101])
        self.assertEqual(cp_store.load("fills").last_block_number, 1101)

    def test_env_config_real_defaults_msk_iam_and_placeholder_validation(self) -> None:
        # Default config uses the real MSK IAM bootstrap + topics and passes validation.
        with mock.patch.dict(os.environ, {}, clear=True):
            default_cfg = load_config_from_env()
        validate_runtime_config(default_cfg)
        self.assertIn("9098", default_cfg.kafka.bootstrap_servers)
        self.assertEqual(default_cfg.kafka.security_protocol, "SASL_SSL")
        self.assertEqual(default_cfg.kafka.sasl_mechanism, "AWS_MSK_IAM")
        self.assertEqual(default_cfg.kafka.aws_region, "ap-northeast-1")
        self.assertEqual(default_cfg.kafka.address_group_id, "hl_user_addresses_group")
        self.assertEqual(default_cfg.concerned_users_topic, DEFAULT_TOPIC_CONCERNED_USERS)
        self.assertEqual(
            [(s.name, s.topic) for s in default_cfg.streams],
            [
                ("fills", DEFAULT_TOPIC_FILLS),
                ("order_statuses", DEFAULT_TOPIC_ORDER_STATUSES),
                ("misc_events", DEFAULT_TOPIC_MISC_EVENTS),
            ],
        )

        # AWS_MSK_IAM translates to librdkafka OAUTHBEARER + oauth_cb.
        prod_dict = default_cfg.kafka.to_librdkafka_dict()
        cons_dict = default_cfg.kafka.to_librdkafka_consumer_dict()
        self.assertEqual(prod_dict["security.protocol"], "SASL_SSL")
        self.assertEqual(prod_dict["sasl.mechanism"], "OAUTHBEARER")
        self.assertTrue(callable(prod_dict["oauth_cb"]))
        self.assertEqual(cons_dict["sasl.mechanism"], "OAUTHBEARER")
        self.assertEqual(cons_dict["group.id"], "hl_user_addresses_group")
        self.assertTrue(callable(cons_dict["oauth_cb"]))

        # Explicit placeholder value must fail runtime validation.
        with mock.patch.dict(
            os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "<KAFKA_BOOTSTRAP_SERVERS>"}, clear=True
        ):
            bad_cfg = load_config_from_env()
        with self.assertRaises(ValueError) as ctx:
            validate_runtime_config(bad_cfg)
        self.assertIn("KAFKA_BOOTSTRAP_SERVERS", str(ctx.exception))

    def test_parse_block_line_rejects_bool_block_number(self) -> None:
        self.assertIsNone(parse_block_line(b'{"block_number":true,"events":[]}\n'))

    def test_metrics_prometheus_render_and_healthz(self) -> None:
        registry = MetricsRegistry(["fills", "order_statuses"])
        self.assertFalse(registry.is_healthy())
        registry.set_alive("fills", True)
        registry.set_alive("order_statuses", True)
        self.assertTrue(registry.is_healthy())
        registry.set_watched_users_count(42)
        registry.inc_address_update("add")
        registry.record_published("fills", 512, 12345, time.time() - 0.5, events_matched=1)
        registry.record_filtered_out("fills", 12346, time.time() - 0.2)
        prom = registry.render_prometheus()
        self.assertIn("hl_collector_watched_users_count 42", prom)
        self.assertIn('hl_collector_address_updates_total{action="add"} 1', prom)
        self.assertIn('hl_collector_messages_published_total{stream="fills"} 1', prom)
        self.assertIn('hl_collector_events_matched_total{stream="fills"} 1', prom)
        self.assertIn('hl_collector_blocks_filtered_out_total{stream="fills"} 1', prom)
        self.assertIn('hl_collector_last_block_number{stream="fills"} 12346', prom)

    def test_inspect_topic_fetch_range_and_cli_args(self) -> None:
        # Exact offset
        self.assertEqual(compute_fetch_range(0, 100, offset=50, limit=5, from_beginning=False), (50, 5))
        self.assertEqual(compute_fetch_range(0, 100, offset=98, limit=5, from_beginning=False), (98, 2))
        self.assertEqual(compute_fetch_range(0, 100, offset=100, limit=5, from_beginning=False), (100, 0))
        # Latest N (default)
        self.assertEqual(compute_fetch_range(0, 100, offset=None, limit=5, from_beginning=False), (95, 5))
        self.assertEqual(compute_fetch_range(10, 13, offset=None, limit=5, from_beginning=False), (10, 3))
        # From beginning
        self.assertEqual(compute_fetch_range(10, 100, offset=None, limit=5, from_beginning=True), (10, 5))
        # Empty partition
        self.assertEqual(compute_fetch_range(5, 5, offset=None, limit=5, from_beginning=False), (5, 0))

        args = build_parser().parse_args(["hl_trade_fills", "-p", "5", "-o", "10", "-n", "3", "--pretty"])
        self.assertEqual(args.topic, "hl_trade_fills")
        self.assertEqual(args.partition, 5)
        self.assertEqual(args.offset, 10)
        self.assertEqual(args.limit, 3)
        self.assertTrue(args.pretty)


if __name__ == "__main__":
    unittest.main()
