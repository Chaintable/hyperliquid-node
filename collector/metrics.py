"""Thread-safe Prometheus metrics and lightweight HTTP server for health/metrics."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


@dataclass
class StreamMetrics:
    messages_published: int = 0
    events_matched: int = 0
    blocks_filtered_out: int = 0
    bytes_published: int = 0
    duplicates_skipped: int = 0
    parse_errors: int = 0
    delivery_errors: int = 0
    block_time_gaps: int = 0
    file_rollovers: int = 0
    last_block_number: int | None = None
    last_block_timestamp: float | None = None
    last_publish_monotonic: float | None = None
    current_file: str | None = None
    alive: bool = False


class MetricsRegistry:
    """Tracks per-stream collector counters/gauges and watched-address stats."""

    def __init__(self, stream_names: list[str]) -> None:
        self._lock = threading.Lock()
        self._streams: dict[str, StreamMetrics] = {
            name: StreamMetrics() for name in stream_names
        }
        self._watched_users_count: int = 0
        self._address_updates: dict[str, int] = {"add": 0, "remove": 0, "replace": 0}
        self._address_parse_errors: int = 0
        self._address_stale_dropped: int = 0
        self._started_at = time.time()

    def set_alive(self, stream: str, alive: bool) -> None:
        with self._lock:
            self._streams[stream].alive = alive

    def set_current_file(self, stream: str, rel_file: str | None) -> None:
        with self._lock:
            self._streams[stream].current_file = rel_file

    def set_watched_users_count(self, count: int) -> None:
        with self._lock:
            self._watched_users_count = count

    def inc_address_update(self, action: str) -> None:
        with self._lock:
            self._address_updates[action] = self._address_updates.get(action, 0) + 1

    def inc_address_parse_error(self) -> None:
        with self._lock:
            self._address_parse_errors += 1

    def inc_address_stale_dropped(self, count: int = 1) -> None:
        with self._lock:
            self._address_stale_dropped += count

    def record_published(
        self,
        stream: str,
        payload_bytes: int,
        block_number: int,
        block_timestamp: float | None,
        events_matched: int = 0,
    ) -> None:
        with self._lock:
            m = self._streams[stream]
            m.messages_published += 1
            m.events_matched += events_matched
            m.bytes_published += payload_bytes
            m.last_block_number = block_number
            if block_timestamp is not None:
                m.last_block_timestamp = block_timestamp
            m.last_publish_monotonic = time.monotonic()

    def record_filtered_out(
        self,
        stream: str,
        block_number: int,
        block_timestamp: float | None,
    ) -> None:
        with self._lock:
            m = self._streams[stream]
            m.blocks_filtered_out += 1
            m.last_block_number = block_number
            if block_timestamp is not None:
                m.last_block_timestamp = block_timestamp

    def inc_duplicate(self, stream: str) -> None:
        with self._lock:
            self._streams[stream].duplicates_skipped += 1

    def inc_parse_error(self, stream: str) -> None:
        with self._lock:
            self._streams[stream].parse_errors += 1

    def inc_delivery_error(self, stream: str) -> None:
        with self._lock:
            self._streams[stream].delivery_errors += 1

    def inc_gap(self, stream: str) -> None:
        with self._lock:
            self._streams[stream].block_time_gaps += 1

    def inc_rollover(self, stream: str) -> None:
        with self._lock:
            self._streams[stream].file_rollovers += 1

    def snapshot(self) -> dict[str, StreamMetrics]:
        with self._lock:
            return {
                name: StreamMetrics(**vars(m)) for name, m in self._streams.items()
            }

    def watched_users_count(self) -> int:
        with self._lock:
            return self._watched_users_count

    def is_healthy(self) -> bool:
        snap = self.snapshot()
        return bool(snap) and all(m.alive for m in snap.values())

    def render_prometheus(self) -> str:
        with self._lock:
            snap = {name: StreamMetrics(**vars(m)) for name, m in self._streams.items()}
            watched_count = self._watched_users_count
            addr_updates = dict(self._address_updates)
            addr_errors = self._address_parse_errors
            addr_stale = self._address_stale_dropped

        now = time.time()
        lines: list[str] = [
            "# HELP hl_collector_uptime_seconds Collector process uptime in seconds.",
            "# TYPE hl_collector_uptime_seconds gauge",
            f"hl_collector_uptime_seconds {max(0.0, now - self._started_at):.3f}",
            "# HELP hl_collector_watched_users_count Number of currently watched user addresses.",
            "# TYPE hl_collector_watched_users_count gauge",
            f"hl_collector_watched_users_count {watched_count}",
            "# HELP hl_collector_address_parse_errors_total Total malformed messages on the concerned-users topic.",
            "# TYPE hl_collector_address_parse_errors_total counter",
            f"hl_collector_address_parse_errors_total {addr_errors}",
            "# HELP hl_collector_address_stale_dropped_total Total stale/out-of-order address updates dropped by version.",
            "# TYPE hl_collector_address_stale_dropped_total counter",
            f"hl_collector_address_stale_dropped_total {addr_stale}",
            "# HELP hl_collector_address_updates_total Total address updates consumed by action.",
            "# TYPE hl_collector_address_updates_total counter",
        ]
        for action, count in sorted(addr_updates.items()):
            lines.append(f'hl_collector_address_updates_total{{action="{action}"}} {count}')

        counter_specs = [
            ("hl_collector_messages_published_total", "Total block messages published to Kafka.", "messages_published"),
            ("hl_collector_events_matched_total", "Total matched user events published to Kafka.", "events_matched"),
            ("hl_collector_blocks_filtered_out_total", "Total blocks skipped because zero events matched watched users.", "blocks_filtered_out"),
            ("hl_collector_bytes_published_total", "Total payload bytes published to Kafka.", "bytes_published"),
            ("hl_collector_duplicates_skipped_total", "Total duplicate block records skipped.", "duplicates_skipped"),
            ("hl_collector_parse_errors_total", "Total malformed JSON lines encountered.", "parse_errors"),
            ("hl_collector_delivery_errors_total", "Total Kafka delivery failures encountered.", "delivery_errors"),
            ("hl_collector_block_time_gaps_total", "Total block_time gaps exceeding warning threshold.", "block_time_gaps"),
            ("hl_collector_file_rollovers_total", "Total hourly file rollovers performed.", "file_rollovers"),
        ]
        for metric_name, help_text, attr in counter_specs:
            lines.append(f"# HELP {metric_name} {help_text}")
            lines.append(f"# TYPE {metric_name} counter")
            for stream, m in sorted(snap.items()):
                lines.append(f'{metric_name}{{stream="{stream}"}} {getattr(m, attr)}')

        lines.append("# HELP hl_collector_stream_alive Whether the stream tailer worker is running (1=yes, 0=no).")
        lines.append("# TYPE hl_collector_stream_alive gauge")
        for stream, m in sorted(snap.items()):
            lines.append(f'hl_collector_stream_alive{{stream="{stream}"}} {1 if m.alive else 0}')

        lines.append("# HELP hl_collector_last_block_number Last processed HyperCore block_number.")
        lines.append("# TYPE hl_collector_last_block_number gauge")
        for stream, m in sorted(snap.items()):
            if m.last_block_number is not None:
                lines.append(f'hl_collector_last_block_number{{stream="{stream}"}} {m.last_block_number}')

        lines.append("# HELP hl_collector_block_lag_seconds Wall-clock lag behind the last processed block_time.")
        lines.append("# TYPE hl_collector_block_lag_seconds gauge")
        for stream, m in sorted(snap.items()):
            if m.last_block_timestamp is not None:
                lag = max(0.0, now - m.last_block_timestamp)
                lines.append(f'hl_collector_block_lag_seconds{{stream="{stream}"}} {lag:.3f}')

        return "\n".join(lines) + "\n"


def start_metrics_server(
    registry: MetricsRegistry, host: str, port: int
) -> tuple[ThreadingHTTPServer, threading.Thread]:
    """Start background HTTP server exposing /metrics and /healthz."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/metrics":
                body = registry.render_prometheus().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/healthz":
                healthy = registry.is_healthy()
                snap = registry.snapshot()
                payload = {
                    "status": "ok" if healthy else "degraded",
                    "watched_users_count": registry.watched_users_count(),
                    "streams": {
                        name: {
                            "alive": m.alive,
                            "current_file": m.current_file,
                            "last_block_number": m.last_block_number,
                            "messages_published": m.messages_published,
                            "events_matched": m.events_matched,
                            "blocks_filtered_out": m.blocks_filtered_out,
                        }
                        for name, m in snap.items()
                    },
                }
                body = (json.dumps(payload) + "\n").encode("utf-8")
                self.send_response(200 if healthy else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: object) -> None:
            return

    server = ThreadingHTTPServer((host, port), Handler)
    thread = threading.Thread(target=server.serve_forever, name="metrics-http", daemon=True)
    thread.start()
    return server, thread
