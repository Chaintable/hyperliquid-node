"""Entrypoint for the HyperCore (Hyperliquid L1) Kafka block collector."""

from __future__ import annotations

import logging
import signal
import sys
import threading
from dataclasses import replace
from types import FrameType

from collector.addresses import KafkaAddressConsumer, WatchedAddressStore
from collector.checkpoint import CheckpointStore
from collector.config import load_config_from_env, validate_runtime_config
from collector.metrics import MetricsRegistry, start_metrics_server
from collector.publisher import ConfluentKafkaPublisher
from collector.tailer import StreamTailer


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(threadName)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
        stream=sys.stdout,
    )


def main() -> int:
    cfg = load_config_from_env()
    _configure_logging(cfg.log_level)
    logger = logging.getLogger("collector.main")

    validate_runtime_config(cfg)

    logger.info(
        "Booting HyperCore Kafka collector: data_dir=%s checkpoint_dir=%s brokers=%s "
        "filter_enabled=%s concerned_users_topic=%s streams=%s",
        cfg.data_dir,
        cfg.checkpoint_dir,
        cfg.kafka.bootstrap_servers,
        cfg.filter_enabled,
        cfg.concerned_users_topic if cfg.filter_enabled else None,
        [(s.name, s.subdir, s.topic) for s in cfg.streams],
    )

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: FrameType | None) -> None:
        logger.info("Received signal %d; initiating graceful shutdown...", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    checkpoint_store = CheckpointStore(cfg.checkpoint_dir)
    registry = MetricsRegistry([s.name for s in cfg.streams])
    metrics_server, _ = start_metrics_server(
        registry, host=cfg.metrics_host, port=cfg.metrics_port
    )
    logger.info(
        "Metrics and health server listening on http://%s:%d",
        cfg.metrics_host,
        cfg.metrics_port,
    )

    address_store: WatchedAddressStore | None = None
    address_consumer: KafkaAddressConsumer | None = None
    address_thread: threading.Thread | None = None
    publishers: list[ConfluentKafkaPublisher] = []
    errors: list[BaseException] = []
    threads: list[threading.Thread] = []

    try:
        # Bootstrap watched user addresses before starting stream tailers so no events
        # are filtered against an incomplete address set after a restart.
        if cfg.filter_enabled:
            address_store = WatchedAddressStore(cfg.checkpoint_dir)
            address_consumer = KafkaAddressConsumer(
                kafka_config=cfg.kafka,
                topic=cfg.concerned_users_topic,
                store=address_store,
                metrics=registry,
                stop_event=stop_event,
                bootstrap_timeout_seconds=cfg.address_bootstrap_timeout_seconds,
            )
            address_consumer.bootstrap()

            def _addr_worker(consumer: KafkaAddressConsumer = address_consumer) -> None:
                try:
                    consumer.run()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                    stop_event.set()

            address_thread = threading.Thread(
                target=_addr_worker, name="address-consumer", daemon=False
            )
            address_thread.start()

        for stream_cfg in cfg.streams:
            stream_kafka_cfg = replace(
                cfg.kafka, client_id=f"{cfg.kafka.client_id}-{stream_cfg.name}"
            )
            publisher = ConfluentKafkaPublisher(stream_kafka_cfg)
            publishers.append(publisher)

            tailer = StreamTailer(
                stream_cfg=stream_cfg,
                collector_cfg=cfg,
                checkpoint_store=checkpoint_store,
                publisher=publisher,
                metrics=registry,
                address_provider=address_store,
                stop_event=stop_event,
            )

            def _worker(t: StreamTailer = tailer) -> None:
                try:
                    t.run()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)
                    stop_event.set()

            th = threading.Thread(
                target=_worker, name=f"tailer-{stream_cfg.name}", daemon=False
            )
            th.start()
            threads.append(th)

        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        stop_event.set()
        for th in threads:
            th.join(timeout=30.0)
        if address_thread is not None:
            address_thread.join(timeout=15.0)
        elif address_consumer is not None:
            address_consumer.close()
        for pub in publishers:
            pub.close()
        metrics_server.shutdown()
        metrics_server.server_close()

    if errors:
        logger.error("Collector exiting with %d worker error(s)", len(errors))
        return 1

    logger.info("Collector shut down cleanly")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
