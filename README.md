# Real-time Crypto Streaming Data Pipeline

> **Status: work in progress (Phase 6 of 7: testing and benchmarks).** Raw trades land
> in the MinIO data lake, OHLCV bars and pipeline metrics in PostgreSQL, and
> a provisioned Grafana dashboard shows both. The full README is written in
> Phase 7.

An end-to-end streaming pipeline: Binance WebSocket trades for BTC/USDT,
ETH/USDT and SOL/USDT go through Kafka (KRaft) into PySpark Structured
Streaming, raw events land in a MinIO data lake as Parquet, and 1-minute and
5-minute OHLCV metrics are upserted into PostgreSQL for Grafana.

```mermaid
flowchart TD
    A[Binance WebSocket API] --> B[Python producer]
    B -->|key = symbol| C[(Kafka: crypto.trades.raw)]
    B -. invalid .-> D[(Kafka: crypto.trades.dlq)]
    C --> E[PySpark Structured Streaming]
    E -. invalid .-> D
    E -->|raw Parquet| F[(MinIO data lake)]
    E -->|OHLCV upsert| G[(PostgreSQL)]
    G --> H[Grafana]
```

## Pinned versions

| Component | Version | Notes |
|---|---|---|
| Kafka | `apache/kafka:4.3.2` | KRaft only (ZooKeeper was removed in Kafka 4.0) |
| Spark | PySpark 3.5.9, Scala 2.12, Java 17 | `spark-sql-kafka-0-10_2.12:3.5.9`, `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` (Phase 3) |
| MinIO | `RELEASE.2025-10-15T17-29-55Z`, built from source | MinIO stopped publishing community images in 2025 |
| PostgreSQL | `postgres:16.16-alpine` | |
| Grafana | `grafana/grafana:12.4.17` | |
| Python | 3.11 (`python:3.11.18-slim-bookworm`) | |

All images run on arm64 (Apple Silicon) and amd64.

## Quick start

Requirements: Docker with Compose v2, about 4 GB of free memory for Docker, `make`.

```bash
make env     # creates .env from .env.example; change the passwords
make up      # builds MinIO (first build takes a few minutes) and starts the stack
make check   # verifies health, topics, bucket, tables and the Grafana datasource
```

| Service | URL |
|---|---|
| Grafana | http://localhost:3001 |
| Spark UI (streaming query statistics) | http://localhost:4040 |
| MinIO console | http://localhost:9001 |
| PostgreSQL | `localhost:15432` |
| Kafka (from the host) | `localhost:9094` |

`make reset` stops everything and deletes all volumes.

### Producer

The producer starts with the stack and streams live trades from Binance.

```bash
make logs s=producer   # JSON logs, with throughput stats every 30 s
make consume n=5       # latest trade messages with key and partition
make dlq               # messages rejected by validation
```

Offline mode replays a deterministic stream (fixed seed) that includes
duplicates, late events and invalid messages:

```bash
PRODUCER_SOURCE=sample docker compose up -d producer
```

Sample data goes into the same topic as live data, so use it on a fresh stack
(`make reset`), not mixed with a live run.

### Stream processing

The Spark job reads the trades topic, validates and deduplicates trades and
computes 1-minute and 5-minute OHLCV bars. Invalid records go to the
dead-letter topic.

```bash
make logs s=spark      # progress of every micro-batch as JSON
```

### Storage

| Output | Where | Written by |
|---|---|---|
| Raw trades (Parquet, zstd) | `s3a://crypto-lake/raw/trades/trade_date=…/trade_hour=…/symbol=…/` | file sink, every 5 minutes |
| 1m / 5m OHLCV bars | PostgreSQL `ohlcv_metrics` | `foreachBatch` UPSERT, every 10 seconds |

```bash
make lake-ls          # Parquet files and sizes in MinIO
make lake-stats       # read the lake back: rows, files, duplicates, trade-id gaps
make verify-binance   # compare closed windows in Postgres with Binance klines
```

`make verify-binance` relies on Binance building its klines from the same
trade stream: a window the pipeline saw completely must match exactly. A
window that overlaps a producer start or a WebSocket reconnect reports
`incomplete`, because Binance does not replay missed trades.

### Dashboard

Grafana at http://localhost:3001 (credentials from `.env`), dashboard
**Crypto Pipeline / Crypto Streaming Pipeline**, provisioned from
`grafana/dashboards/crypto-pipeline.json`. Filters: symbol, window size
(1m/5m) and streaming query.

| Panel | Source |
|---|---|
| Candlesticks + volume, latest bar, quote volume | `ohlcv_metrics` |
| Data freshness per symbol | `now() - max(last_trade_time)` |
| Query status (UP / STALE), restarts, Kafka lag | `streaming_query_metrics`, one row per micro-batch, written by the query listener |
| Newest trade -> Postgres latency, replayed batches | `sink_commit_metrics`, written in the same transaction as the bars |
| Throughput, rows per batch, batch duration, watermark delay, late rows, DLQ count, state size | `streaming_query_metrics` |

Each panel's description (the (i) icon) says what its number does and does
not measure. In short: the latency and Kafka lag panels do not show an
outage, because nothing is written while Spark is down and the first batch
after a restart reads the whole backlog at once; data freshness and the query
status table do.

```bash
make check-dashboard   # run every panel query through Grafana's API; fails on errors or empty panels
```

### Tests

Tests run in a Python 3.11 container, so the host Python version does not matter.

```bash
make test-unit          # no running stack needed
make test-spark         # Spark transformations and streaming semantics
make test-integration   # needs `make up`
make lint
```

### Correctness and failure tests

```bash
make reconcile      # recompute closed windows from the raw lake, compare with Postgres column by column
make failure-test   # kill Spark, freeze Postgres, stop Kafka and MinIO in turn, then reconcile
```

`make reconcile` also checks that no Kafka offset is stored twice in the lake
(the file sink's exactly-once guarantee). For `make failure-test`, a shorter
lake trigger keeps the run short:

```bash
LAKE_TRIGGER_INTERVAL="30 seconds" docker compose up -d spark
```

### Benchmark

```bash
PRODUCER_SOURCE=sample make up   # benchmark trades go into the lake and Postgres
make bench args="--rates 500,2000,5000"
```

Results are written to `benchmarks/results/` (not committed). Measured
results, the configuration bug the benchmark found, and the failure-test runs
are in [docs/benchmarks.md](docs/benchmarks.md).

### CI

`.github/workflows/ci.yml` runs on every push and pull request:

| Job | What it does |
|---|---|
| Lint | `ruff check`, `ruff format --check` |
| Unit tests | `pytest tests/unit` on Python 3.11 |
| Spark tests | builds the Spark image, runs `tests/spark` inside it |
| End-to-end | starts the whole stack with the sample source, then `make check`, integration tests, `make reconcile`, `make check-dashboard` and `make failure-test` |
| arm64 images | builds the producer and Spark images for `linux/arm64` under QEMU |

CI uses the sample source because Binance answers HTTP 451 to US IP
addresses, where GitHub-hosted runners are.

## License

MIT
