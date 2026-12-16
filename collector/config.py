"""Configuration loaded from environment variables for the HyperCore Kafka collector."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

# Broker placeholder to be replaced via environment variables in deployment.
PLACEHOLDER_BOOTSTRAP_SERVERS = "<KAFKA_BOOTSTRAP_SERVERS>"

# Real Kafka topic names.
DEFAULT_TOPIC_FILLS = "hl_trade_fills"
DEFAULT_TOPIC_ORDER_STATUSES = "hl_order_statuses"
DEFAULT_TOPIC_MISC_EVENTS = "hl_misc_events"
DEFAULT_TOPIC_CONCERNED_USERS = "hl_user_addresses"


@dataclass(frozen=True)
class StreamConfig:
    """Configuration for a single HyperCore --batch-by-block output stream."""

    name: str
    subdir: str
    topic: str


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka cluster connection and producer settings."""

    bootstrap_servers: str = PLACEHOLDER_BOOTSTRAP_SERVERS
    client_id: str = "hyperliquid-collector"
    acks: str = "all"
    compression_type: str = "lz4"
    message_max_bytes: int = 10 * 1024 * 1024  # 10 MiB
    linger_ms: int = 20
    batch_size: int = 262144  # 256 KiB
    delivery_timeout_ms: int = 30000
    request_timeout_ms: int = 10000
    enable_idempotence: bool = True
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = ""
    ssl_ca_location: str = ""

    def to_librdkafka_dict(self) -> dict[str, object]:
        cfg: dict[str, object] = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "acks": self.acks,
            "compression.type": self.compression_type,
            "message.max.bytes": self.message_max_bytes,
            "linger.ms": self.linger_ms,
            "batch.size": self.batch_size,
            "delivery.timeout.ms": self.delivery_timeout_ms,
            "request.timeout.ms": self.request_timeout_ms,
            "enable.idempotence": self.enable_idempotence,
            "max.in.flight.requests.per.connection": 5,
            "security.protocol": self.security_protocol,
        }
        if self.sasl_mechanism:
            cfg["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            cfg["sasl.username"] = self.sasl_username
        if self.sasl_password:
            cfg["sasl.password"] = self.sasl_password
        if self.ssl_ca_location:
            cfg["ssl.ca.location"] = self.ssl_ca_location
        return cfg


@dataclass(frozen=True)
class CollectorConfig:
    """Top-level collector configuration."""

    data_dir: str = "/home/hluser/hl/data"
    checkpoint_dir: str = "/var/lib/hl-collector/checkpoints"
    start_mode: str = "latest"  # "latest" or "earliest"
    filter_enabled: bool = True
    concerned_users_topic: str = DEFAULT_TOPIC_CONCERNED_USERS
    address_bootstrap_timeout_seconds: float = 60.0
    poll_interval_seconds: float = 0.05
    rollover_grace_seconds: float = 2.0
    checkpoint_save_interval_seconds: float = 5.0
    batch_max_messages: int = 500
    batch_max_bytes: int = 8 * 1024 * 1024  # 8 MiB per flush cycle
    gap_warn_seconds: float = 15.0
    retry_backoff_seconds: float = 1.0
    retry_max_backoff_seconds: float = 15.0
    metrics_host: str = "0.0.0.0"
    metrics_port: int = 9108
    log_level: str = "INFO"
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    streams: tuple[StreamConfig, ...] = (
        StreamConfig(
            name="fills",
            subdir="node_fills_by_block",
            topic=DEFAULT_TOPIC_FILLS,
        ),
        StreamConfig(
            name="order_statuses",
            subdir="node_order_statuses_by_block",
            topic=DEFAULT_TOPIC_ORDER_STATUSES,
        ),
        StreamConfig(
            name="misc_events",
            subdir="misc_events_by_block",
            topic=DEFAULT_TOPIC_MISC_EVENTS,
        ),
    )


def _is_placeholder(value: str) -> bool:
    v = value.strip()
    return not v or (v.startswith("<") and v.endswith(">"))


def validate_runtime_config(cfg: CollectorConfig) -> None:
    """Ensure Kafka broker and topic placeholders have been configured before startup."""
    missing: list[str] = []
    if _is_placeholder(cfg.kafka.bootstrap_servers):
        missing.append(f"KAFKA_BOOTSTRAP_SERVERS={cfg.kafka.bootstrap_servers!r}")
    if cfg.filter_enabled and _is_placeholder(cfg.concerned_users_topic):
        missing.append(f"KAFKA_TOPIC_CONCERNED_USERS={cfg.concerned_users_topic!r}")
    for s in cfg.streams:
        if _is_placeholder(s.topic):
            missing.append(f"KAFKA_TOPIC_{s.name.upper()}={s.topic!r}")
    if missing:
        raise ValueError(
            "Unconfigured Kafka placeholder(s); set real broker/topic values before running: "
            + ", ".join(missing)
        )


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw.strip())


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw.strip())


def load_config_from_env() -> CollectorConfig:
    """Build CollectorConfig from environment variables."""
    start_mode = os.environ.get("HL_START_MODE", "latest").strip().lower()
    if start_mode not in ("latest", "earliest"):
        raise ValueError(f"HL_START_MODE must be 'latest' or 'earliest', got {start_mode!r}")

    enabled_raw = os.environ.get(
        "HL_STREAMS", "fills,order_statuses,misc_events"
    ).strip()
    enabled_names = [s.strip() for s in enabled_raw.split(",") if s.strip()]

    stream_defaults = {
        "fills": (
            os.environ.get("HL_FILLS_SUBDIR", "node_fills_by_block").strip(),
            os.environ.get("KAFKA_TOPIC_FILLS", DEFAULT_TOPIC_FILLS).strip(),
        ),
        "order_statuses": (
            os.environ.get(
                "HL_ORDER_STATUSES_SUBDIR", "node_order_statuses_by_block"
            ).strip(),
            os.environ.get(
                "KAFKA_TOPIC_ORDER_STATUSES", DEFAULT_TOPIC_ORDER_STATUSES
            ).strip(),
        ),
        "misc_events": (
            os.environ.get("HL_MISC_EVENTS_SUBDIR", "misc_events_by_block").strip(),
            os.environ.get(
                "KAFKA_TOPIC_MISC_EVENTS", DEFAULT_TOPIC_MISC_EVENTS
            ).strip(),
        ),
    }

    streams: list[StreamConfig] = []
    for name in enabled_names:
        if name not in stream_defaults:
            raise ValueError(
                f"Unknown stream {name!r} in HL_STREAMS; expected subset of {sorted(stream_defaults)}"
            )
        subdir, topic = stream_defaults[name]
        streams.append(StreamConfig(name=name, subdir=subdir, topic=topic))

    if not streams:
        raise ValueError("HL_STREAMS must enable at least one stream")

    kafka_cfg = KafkaConfig(
        bootstrap_servers=os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", PLACEHOLDER_BOOTSTRAP_SERVERS
        ).strip(),
        client_id=os.environ.get("KAFKA_CLIENT_ID", "hyperliquid-collector").strip(),
        acks=os.environ.get("KAFKA_ACKS", "all").strip(),
        compression_type=os.environ.get("KAFKA_COMPRESSION_TYPE", "lz4").strip(),
        message_max_bytes=_env_int("KAFKA_MESSAGE_MAX_BYTES", 10 * 1024 * 1024),
        linger_ms=_env_int("KAFKA_LINGER_MS", 20),
        batch_size=_env_int("KAFKA_BATCH_SIZE", 262144),
        delivery_timeout_ms=_env_int("KAFKA_DELIVERY_TIMEOUT_MS", 30000),
        request_timeout_ms=_env_int("KAFKA_REQUEST_TIMEOUT_MS", 10000),
        enable_idempotence=_env_bool("KAFKA_ENABLE_IDEMPOTENCE", True),
        security_protocol=os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip(),
        sasl_mechanism=os.environ.get("KAFKA_SASL_MECHANISM", "").strip(),
        sasl_username=os.environ.get("KAFKA_SASL_USERNAME", "").strip(),
        sasl_password=os.environ.get("KAFKA_SASL_PASSWORD", "").strip(),
        ssl_ca_location=os.environ.get("KAFKA_SSL_CA_LOCATION", "").strip(),
    )

    return CollectorConfig(
        data_dir=os.environ.get("HL_DATA_DIR", "/home/hluser/hl/data").strip(),
        checkpoint_dir=os.environ.get(
            "HL_CHECKPOINT_DIR", "/var/lib/hl-collector/checkpoints"
        ).strip(),
        start_mode=start_mode,
        filter_enabled=_env_bool("HL_FILTER_ENABLED", True),
        concerned_users_topic=os.environ.get(
            "KAFKA_TOPIC_CONCERNED_USERS", DEFAULT_TOPIC_CONCERNED_USERS
        ).strip(),
        address_bootstrap_timeout_seconds=_env_float(
            "HL_ADDRESS_BOOTSTRAP_TIMEOUT_SECONDS", 60.0
        ),
        poll_interval_seconds=_env_float("HL_POLL_INTERVAL_SECONDS", 0.05),
        rollover_grace_seconds=_env_float("HL_ROLLOVER_GRACE_SECONDS", 2.0),
        checkpoint_save_interval_seconds=_env_float(
            "HL_CHECKPOINT_SAVE_INTERVAL_SECONDS", 5.0
        ),
        batch_max_messages=_env_int("HL_BATCH_MAX_MESSAGES", 500),
        batch_max_bytes=_env_int("HL_BATCH_MAX_BYTES", 8 * 1024 * 1024),
        gap_warn_seconds=_env_float("HL_GAP_WARN_SECONDS", 15.0),
        retry_backoff_seconds=_env_float("HL_RETRY_BACKOFF_SECONDS", 1.0),
        retry_max_backoff_seconds=_env_float("HL_RETRY_MAX_BACKOFF_SECONDS", 15.0),
        metrics_host=os.environ.get("HL_METRICS_HOST", "0.0.0.0").strip(),
        metrics_port=_env_int("HL_METRICS_PORT", 9108),
        log_level=os.environ.get("HL_LOG_LEVEL", "INFO").strip().upper(),
        kafka=kafka_cfg,
        streams=tuple(streams),
    )
