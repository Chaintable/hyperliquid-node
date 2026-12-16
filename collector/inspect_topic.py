#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "aws-msk-iam-sasl-signer-python>=1.0.2",
#   "botocore[crt]",
# ]
# ///
"""Inspect and pick messages by partition/offset from HyperCore MSK topics.

Usage examples (from local workstation after `aws login`):
  # Pick 1 exact message at partition 5, offset 0 (pretty-printed):
  uv run collector/inspect_topic.py hl_trade_fills -p 5 -o 0 -n 1 --pretty

  # Pick 10 messages starting at offset 100 on partition 5:
  uv run collector/inspect_topic.py hl_order_statuses -p 5 -o 100 -n 10

  # Tail latest 5 messages across all partitions:
  uv run collector/inspect_topic.py hl_trade_fills -n 5

  # Show partition watermarks (low/high/count) only:
  uv run collector/inspect_topic.py hl_order_statuses --watermarks-only

  # Run directly inside VPC (no SSH hop):
  python3 -m collector.inspect_topic hl_user_addresses --local --from-beginning
"""

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import time
from typing import Sequence

DEFAULT_BOOTSTRAP = (
    "b-1.rabbyhyperliquidt.p70vo0.c4.kafka.ap-northeast-1.amazonaws.com:9098,"
    "b-2.rabbyhyperliquidt.p70vo0.c4.kafka.ap-northeast-1.amazonaws.com:9098"
)
DEFAULT_REGION = "ap-northeast-1"
DEFAULT_SSH_HOST = "hyper-s3"
DEFAULT_DOCKER_IMAGE = "hyperliquid-node-collector"
DEFAULT_REMOTE_SCRIPT = "/opt/apps/hyperliquid-node/collector/inspect_topic.py"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Inspect or pick messages by partition/offset from HyperCore MSK Kafka topics."
    )
    p.add_argument(
        "topic",
        help="Kafka topic name (e.g. hl_trade_fills, hl_order_statuses, hl_misc_events, hl_user_addresses)",
    )
    p.add_argument(
        "-p",
        "--partition",
        type=int,
        default=None,
        help="Specific partition ID (default: all partitions)",
    )
    p.add_argument(
        "-o",
        "--offset",
        type=int,
        default=None,
        help="Starting offset to read from (requires -p/--partition if topic has multiple partitions, "
        "otherwise applies to selected partition(s))",
    )
    p.add_argument(
        "-n",
        "--limit",
        type=int,
        default=5,
        help="Maximum messages to print per partition (default: 5)",
    )
    p.add_argument(
        "--from-beginning",
        action="store_true",
        help="Start from earliest available offset (ignored if --offset is given)",
    )
    p.add_argument(
        "--watermarks-only",
        action="store_true",
        help="Print partition low/high watermarks and counts without reading messages",
    )
    p.add_argument(
        "--key-filter",
        default=None,
        help="Only print messages whose key matches this address/substring (case-insensitive)",
    )
    p.add_argument(
        "--pretty",
        action="store_true",
        help="Pretty-print JSON message values",
    )
    p.add_argument(
        "--raw",
        action="store_true",
        help="Print only raw JSON message values (one per line, pipe-friendly for jq)",
    )
    p.add_argument(
        "--bootstrap",
        default=DEFAULT_BOOTSTRAP,
        help="Kafka bootstrap servers (default: rabby-hyperliquid-trading-data MSK :9098)",
    )
    p.add_argument(
        "--region",
        default=DEFAULT_REGION,
        help=f"AWS region for MSK IAM token signing (default: {DEFAULT_REGION})",
    )
    p.add_argument(
        "--timeout",
        type=float,
        default=5.0,
        help="Poll timeout in seconds per partition (default: 5.0)",
    )
    p.add_argument(
        "--local",
        action="store_true",
        help="Connect directly to Kafka from this host (use inside VPC instead of SSH jump)",
    )
    p.add_argument(
        "--ssh-host",
        default=DEFAULT_SSH_HOST,
        help=f"SSH host inside VPC used to reach private MSK (default: {DEFAULT_SSH_HOST})",
    )
    p.add_argument(
        "--docker-image",
        default=DEFAULT_DOCKER_IMAGE,
        help=f"Docker image on --ssh-host containing confluent-kafka (default: {DEFAULT_DOCKER_IMAGE})",
    )
    p.add_argument(
        "--token-stdin",
        action="store_true",
        help=argparse.SUPPRESS,  # Internal flag for receiving pre-signed OAuth token over stdin
    )
    return p


def compute_fetch_range(
    low: int,
    high: int,
    offset: int | None,
    limit: int,
    from_beginning: bool,
) -> tuple[int, int]:
    """Compute (start_offset, target_count) clamped to [low, high)."""
    if high <= low or limit <= 0:
        return high, 0

    if offset is not None:
        start = max(low, offset)
        if start >= high:
            return start, 0
        return start, min(limit, high - start)

    if from_beginning:
        return low, min(limit, high - low)

    # Default: latest `limit` messages
    start = max(low, high - limit)
    return start, high - start


def _run_via_ssh(args: argparse.Namespace) -> int:
    from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

    token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(args.region)
    tok_json = json.dumps({"token": token, "expiry_s": expiry_ms / 1000.0})

    remote_args: list[str] = [
        args.topic,
        "--local",
        "--token-stdin",
        "--bootstrap",
        args.bootstrap,
        "--region",
        args.region,
        "--limit",
        str(args.limit),
        "--timeout",
        str(args.timeout),
    ]
    if args.partition is not None:
        remote_args.extend(["--partition", str(args.partition)])
    if args.offset is not None:
        remote_args.extend(["--offset", str(args.offset)])
    if args.from_beginning:
        remote_args.append("--from-beginning")
    if args.watermarks_only:
        remote_args.append("--watermarks-only")
    if args.key_filter:
        remote_args.extend(["--key-filter", args.key_filter])
    if args.pretty:
        remote_args.append("--pretty")
    if args.raw:
        remote_args.append("--raw")

    remote_script_args = " ".join(shlex.quote(a) for a in remote_args)
    remote_cmd = (
        f"sudo docker run -i --rm "
        f"-v {shlex.quote(DEFAULT_REMOTE_SCRIPT)}:/app/collector/inspect_topic.py:ro "
        f"{shlex.quote(args.docker_image)} "
        f"python3 /app/collector/inspect_topic.py {remote_script_args}"
    )

    proc = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", args.ssh_host, remote_cmd],
        input=tok_json,
        text=True,
    )
    return proc.returncode


def _run_local(args: argparse.Namespace) -> int:
    from confluent_kafka import Consumer, TopicPartition

    if args.token_stdin:
        tok = json.loads(sys.stdin.read())

        def oauth_cb(_cfg: str) -> tuple[str, float]:
            return tok["token"], tok["expiry_s"]
    else:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        def oauth_cb(_cfg: str) -> tuple[str, float]:
            token, expiry_ms = MSKAuthTokenProvider.generate_auth_token(args.region)
            return token, expiry_ms / 1000.0

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": "admin-inspect",
            "enable.auto.commit": False,
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "OAUTHBEARER",
            "oauth_cb": oauth_cb,
        }
    )

    try:
        md = consumer.list_topics(topic=args.topic, timeout=10.0)
        tmd = md.topics.get(args.topic)
        if tmd is None or tmd.error is not None:
            err = tmd.error if tmd is not None else "topic not found"
            print(f"ERROR: cannot describe topic {args.topic!r}: {err}", file=sys.stderr)
            return 1

        all_pids = sorted(tmd.partitions.keys())
        if args.partition is not None:
            if args.partition not in all_pids:
                print(
                    f"ERROR: partition {args.partition} not found in {args.topic} (available: {all_pids})",
                    file=sys.stderr,
                )
                return 1
            target_pids = [args.partition]
        else:
            target_pids = all_pids

        key_filter_lower = args.key_filter.lower() if args.key_filter else None

        for pid in target_pids:
            lo, hi = consumer.get_watermark_offsets(
                TopicPartition(args.topic, pid), timeout=10.0, cached=False
            )
            if not args.raw:
                print(f"=== {args.topic} partition={pid} low={lo} high={hi} count={hi - lo} ===")

            if args.watermarks_only or hi <= lo:
                continue

            if args.offset is not None and (args.offset < lo or args.offset >= hi):
                if not args.raw:
                    print(
                        f"  (requested offset {args.offset} outside available range [{lo}, {hi - 1}])"
                    )
                continue

            start, to_read = compute_fetch_range(
                low=lo,
                high=hi,
                offset=args.offset,
                limit=args.limit,
                from_beginning=args.from_beginning,
            )
            if to_read <= 0:
                continue

            consumer.assign([TopicPartition(args.topic, pid, start)])
            printed = 0
            scanned = 0
            deadline = time.monotonic() + args.timeout

            while printed < args.limit and time.monotonic() < deadline:
                # Stop once we've reached the snapshot high watermark unless filtering needs more scan.
                if key_filter_lower is None and scanned >= to_read:
                    break
                msg = consumer.poll(0.5)
                if msg is None:
                    if scanned >= (hi - start):
                        break
                    continue
                if msg.error():
                    print(f"  WARN: {msg.error()}", file=sys.stderr)
                    continue

                scanned += 1
                key_str = msg.key().decode("utf-8", errors="replace") if msg.key() else ""
                if key_filter_lower is not None and key_filter_lower not in key_str.lower():
                    if msg.offset() + 1 >= hi:
                        break
                    continue

                val_str = (
                    msg.value().decode("utf-8", errors="replace")
                    if msg.value() is not None
                    else "<tombstone>"
                )
                if args.pretty and msg.value() is not None:
                    try:
                        val_str = json.dumps(json.loads(val_str), indent=2, ensure_ascii=False)
                    except ValueError:
                        pass

                if args.raw:
                    print(val_str)
                else:
                    hdrs = {
                        k: (v.decode("utf-8", errors="replace") if isinstance(v, bytes) else v)
                        for k, v in (msg.headers() or [])
                    }
                    print(f"  [partition={msg.partition()} offset={msg.offset()} key={key_str}] headers={hdrs}")
                    print(val_str)
                printed += 1

                if msg.offset() + 1 >= hi:
                    break
    finally:
        consumer.close()

    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.local:
        return _run_local(args)
    return _run_via_ssh(args)


if __name__ == "__main__":
    raise SystemExit(main())
