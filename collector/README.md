# HyperCore Kafka Collector

Sidecar Python service that:
1. Consumes **concerned user addresses** from `hl_user_addresses` and maintains an in-memory + disk-persisted watch set.
2. Tails HyperCore (`hl-node`) `--batch-by-block` hourly output files on disk.
3. Filters and unpacks each block into **individual per-event Kafka messages** (1 message = 1 event), partitioned by lowercase `user` address across 6 partitions.

## Expected Node Flags (`hyper-s3`)

Run `hl-visor run-non-validator` with:

```text
--write-fills
--write-order-statuses
--write-misc-events
--batch-by-block
--disable-output-file-buffering
```

This writes hourly files (one JSON block object per line) under:
- `/data/hyper/data/node_fills_by_block/hourly/{YYYYMMDD}/{0..23}`
- `/data/hyper/data/node_order_statuses_by_block/hourly/{YYYYMMDD}/{0..23}`
- `/data/hyper/data/misc_events_by_block/hourly/{YYYYMMDD}/{0..23}`

## Concerned Users Input Topic (`hl_user_addresses`)

On startup, the collector uses **direct partition assignment** (`assign()`, no broker-side consumer group) paired with a local atomic snapshot (`/var/lib/hl-collector/checkpoints/watched_users.json`):
- **Bootstrap:** Catches up every partition of `hl_user_addresses` from saved offsets (or offset `0` on first run) to current high watermarks **before** starting the file tailers, ensuring no events are missed on restart.
- **Live updates:** Stays subscribed in the background to dynamically add/remove addresses with zero lock contention on the tailer hot path.
- Works with both **log-compacted** (`cleanup.policy=compact`) and **time-retained** Kafka topics.

### Accepted Message Formats (all addresses normalized to lowercase)

- **Primary production format:**
  - Key: `"0x..."` (lowercase user address)
  - Value: `{"version": 1765874939000, "action": "add" | "remove", "user_addr": "0x..."}`
  - `version` (millisecond timestamp) is persisted per address in `watched_users.json`; late/out-of-order messages with `version < last_version` for that address are dropped and counted in `hl_collector_address_stale_dropped_total`.
- **Also supported:**
  - Batch/alternative JSON fields (`address`/`user`, `addresses`/`users`/`user_addrs`, `op`/`type`, `replace` snapshot).
  - Compacted-topic tombstone: Kafka key = `"0x..."` with empty/`null` value removes that address.
  - Plain string / JSON array: `"0x..."` or `["0x...", ...]` adds address(es).

## Output Kafka Topics, Partitioning & Event Payload

| Stream | Source Subdir | Default Topic | Partitions | Partition Key | Matched Fields |
|---|---|---|---|---|---|
| `fills` | `node_fills_by_block` | `hl_trade_fills` | 6 | `user` (`0x...` lowercase) | `event[0]` (fill owner; HyperCore emits separate entries for both counterparties) |
| `order_statuses` | `node_order_statuses_by_block` | `hl_order_statuses` | 6 | `user` (`0x...` lowercase) | `event.user` |
| `misc_events` | `misc_events_by_block` | `hl_misc_events` | 6 | `user` (`0x...` lowercase) | `LedgerUpdate.users` / `delta.{user,destination,liquidatedUser,vault}` (emits 1 message per matched user), `CDeposit`/`CWithdrawal`/`Delegation.user`, `Funding.deltas[].user` (split per matched user with only that user's deltas), `ValidatorRewards` |

### Message Format (1 Kafka message = 1 event)

- **Kafka Key:** UTF-8 lowercase `user` address (e.g. `b"0x1111...1111"`). Kafka's producer partitioner hashes this key deterministically onto one of the 6 partitions, preserving strict chronological order per user while allowing up to 6 parallel consumers.
- **Kafka Headers:** `stream`, `user`, `block_number`, `event_index`, `block_time`.
- **Kafka Value (JSON):**
  ```json
  {
    "block_number": 845123456,
    "block_time": "2026-12-15T07:12:34.123456789",
    "local_time": "2026-12-15T07:12:34.210543120",
    "user": "0x1111111111111111111111111111111111111111",
    "event": { ... }
  }
  ```
  - For `hl_trade_fills`: `event` is the fill object (`coin`, `px`, `sz`, `side`, `dir`, `closedPnl`, `oid`, `tid`, `liquidation`, ...).
  - For `hl_order_statuses`: `event` is the order status object (`time`, `user`, `hash`, `status`, `order`, ...).
  - For `hl_misc_events`: `event` is the misc event object (`time`, `hash`, `inner`, ...), with `Funding.deltas` trimmed to only `user`'s deltas.

## Restart, Rollover & Gap Handling

- **Atomic block-boundary checkpoints:** Each stream writes `{rel_file, inode, byte_offset, last_block_number, last_block_time}` to `/var/lib/hl-collector/checkpoints/{stream}.json` only **after** every event in a block is acknowledged by Kafka. If delivery fails mid-block, the tailer rewinds to the start of that block and retries (at-least-once delivery, zero dropped events).
- **Partial lines & crash recovery:** Incomplete lines without `\n` wait for `hl-node` to finish flushing; hard-crash corrupted prefixes followed by valid JSON on the same line are recovered automatically.
- **Replay deduplication:** Blocks with `block_number <= last_block_number` are skipped.
- **Pruned-file recovery:** If a saved file was pruned while offline, the tailer scans available hourly files chronologically, O(1) fast-skipping files whose tail `block_number <= last_block_number`.
- **Hourly rollover:** Drains the active file and waits `HL_ROLLOVER_GRACE_SECONDS` (default `2.0s`) of quiet EOF before stepping sequentially to the next hourly file.
- **Gap detection:** Logs a warning and increments `hl_collector_block_time_gaps_total` when `block_time - prev_block_time > HL_GAP_WARN_SECONDS` (default `15s`).

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `b-1.rabbyhyperliquidt.p70vo0.c4.kafka.ap-northeast-1.amazonaws.com:9098,b-2...` | MSK SASL/IAM bootstrap brokers (port `9098`) |
| `KAFKA_CLIENT_ID` | `hyperliquid-collector` | Base Kafka client ID (`-<stream>` appended) |
| `KAFKA_ADDRESS_GROUP_ID` | `hl_user_addresses_group` | Local `group.id` aligned with `msk-hl-user-addresses-consumer` |
| `KAFKA_TOPIC_CONCERNED_USERS` | `hl_user_addresses` | Input topic delivering watched user addresses |
| `KAFKA_TOPIC_FILLS` | `hl_trade_fills` | Output topic for matched fill events |
| `KAFKA_TOPIC_ORDER_STATUSES` | `hl_order_statuses` | Output topic for matched order status events |
| `KAFKA_TOPIC_MISC_EVENTS` | `hl_misc_events` | Output topic for matched misc/ledger events |
| `KAFKA_ACKS` | `all` | Kafka producer `acks` setting |
| `KAFKA_COMPRESSION_TYPE` | `lz4` | Kafka producer compression (`lz4`, `zstd`, `snappy`, `none`) |
| `KAFKA_MESSAGE_MAX_BYTES` | `10485760` | Producer max message size in bytes |
| `KAFKA_ENABLE_IDEMPOTENCE` | `true` | Enable idempotent Kafka producer |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | Security protocol (`SASL_SSL` for MSK IAM port `9098`) |
| `KAFKA_SASL_MECHANISM` | `AWS_MSK_IAM` | Translates automatically to `OAUTHBEARER` + `aws-msk-iam-sasl-signer-python` |
| `KAFKA_AWS_REGION` | `ap-northeast-1` | AWS region for MSK IAM token signing (via IMDSv2 hop limit 2) |
| `KAFKA_SASL_USERNAME` | *(empty)* | Optional SASL username |
| `KAFKA_SASL_PASSWORD` | *(empty)* | Optional SASL password |
| `KAFKA_SSL_CA_LOCATION` | *(empty)* | Optional CA cert path |
| `HL_FILTER_ENABLED` | `true` | Filter by concerned users (`false` emits all events with a user address) |
| `HL_ADDRESS_BOOTSTRAP_TIMEOUT_SECONDS` | `60.0` | Max wait for initial `hl_user_addresses` catch-up |
| `HL_DATA_DIR` | `/home/hluser/hl/data` | Mounted HyperCore data directory |
| `HL_CHECKPOINT_DIR` | `/var/lib/hl-collector/checkpoints` | Checkpoint & watched-users directory (mounted from `/data/hyper/collector-checkpoints`) |
| `HL_STREAMS` | `fills,order_statuses,misc_events` | Comma-separated streams to enable |
| `HL_START_MODE` | `latest` | Initial cursor when no checkpoint exists (`latest` or `earliest`) |
| `HL_BATCH_MAX_MESSAGES` | `500` | Max events per producer flush cycle |
| `HL_CHECKPOINT_SAVE_INTERVAL_SECONDS` | `5.0` | Periodic save interval when blocks are filtered out |
| `HL_ROLLOVER_GRACE_SECONDS` | `2.0` | Quiet-EOF wait before switching to next hour file |
| `HL_GAP_WARN_SECONDS` | `15.0` | Warn threshold for `block_time` jumps |
| `HL_METRICS_PORT` | `9108` | HTTP port for `/metrics` (Prometheus) and `/healthz` |
| `HL_LOG_LEVEL` | `INFO` | Python log level |

## Running on `hyper-s3`

```bash
mkdir -p /data/hyper/collector-checkpoints
chown -R 10000:10000 /data/hyper

# Uses hyper-s3's IMDSv2 IAM profile (rabby-hyperliquid-trading-data-ec2) for MSK SASL/IAM auth.
docker compose -f compose.hyper-s3.yml up -d --build
```

Check health and Prometheus metrics:

```bash
curl -s http://localhost:9108/healthz
curl -s http://localhost:9108/metrics
```

## Inspecting Topic Messages (`inspect_topic.py`)

`collector/inspect_topic.py` lets you inspect partition watermarks and pick messages by partition/offset from any of the four MSK topics (`hl_trade_fills`, `hl_order_statuses`, `hl_misc_events`, `hl_user_addresses`).

### How It Works & Prerequisites

- **From your workstation (default SSH-jump mode):**
  - Requires `uv`, an active `aws login` session with `msk-rabby-hyperliquid-trading-data-admin` (or read permission), and SSH access to `hyper-s3`.
  - Signs a short-lived MSK IAM OAuth token locally and pipes it over stdin into `hyper-s3`'s `hyperliquid-node-collector` Docker image (zero AWS credentials are written to `hyper-s3`).
- **Directly inside the VPC (`--local`):**
  - Connects straight to MSK port `9098` without SSH, using the host/pod's IAM role (IMDSv2/IRSA).

### CLI Options

| Flag | Default | Description |
|---|---|---|
| `topic` | *(required)* | Kafka topic (`hl_trade_fills`, `hl_order_statuses`, `hl_misc_events`, `hl_user_addresses`) |
| `-p`, `--partition INT` | all partitions | Inspect only this partition ID |
| `-o`, `--offset INT` | latest `-n` | Start reading at this exact offset (clamped to `[low, high)`) |
| `-n`, `--limit INT` | `5` | Maximum number of messages to print per partition |
| `--from-beginning` | `false` | Start from each partition's earliest offset (ignored if `--offset` is set) |
| `--watermarks-only` | `false` | Show each partition's `low`, `high`, and `count` without reading messages |
| `--key-filter STR` | *(none)* | Only print messages whose key contains this string/address (case-insensitive) |
| `--pretty` | `false` | Pretty-print JSON message values |
| `--raw` | `false` | Print raw JSON values only (one per line, for piping to `jq`) |
| `--local` | `false` | Connect directly to MSK from the current host (no SSH hop) |
| `--ssh-host HOST` | `hyper-s3` | SSH host inside the VPC used to reach private MSK |
| `--docker-image IMG` | `hyperliquid-node-collector` | Docker image on `--ssh-host` with `confluent-kafka` installed |
| `--bootstrap ADDRS` | MSK `:9098` brokers | Override Kafka bootstrap servers |
| `--region REGION` | `ap-northeast-1` | AWS region for MSK IAM token signing |
| `--timeout SEC` | `5.0` | Poll timeout per partition in seconds |

### Examples

```bash
# Pick 1 exact message at partition 5, offset 0 (pretty-printed JSON)
uv run collector/inspect_topic.py hl_trade_fills -p 5 -o 0 -n 1 --pretty

# Pick 10 messages starting at offset 100 on partition 5
uv run collector/inspect_topic.py hl_order_statuses -p 5 -o 100 -n 10

# Tail the latest 5 messages across all partitions
uv run collector/inspect_topic.py hl_trade_fills -n 5

# Inspect all messages in hl_user_addresses from offset 0
uv run collector/inspect_topic.py hl_user_addresses --from-beginning -n 50 --pretty

# Check partition low/high watermarks and counts only
uv run collector/inspect_topic.py hl_order_statuses --watermarks-only

# Filter by user address and pipe raw JSON to jq
uv run collector/inspect_topic.py hl_trade_fills -p 5 -o 0 -n 5 --key-filter 0x3e78 --raw | jq .

# Run directly inside the VPC (e.g. from an EKS pod or VPC host with IAM read role)
python3 -m collector.inspect_topic hl_user_addresses --local --from-beginning
```

## Running Unit Tests

```bash
python3 -m unittest discover -s collector/tests -t . -v
```
