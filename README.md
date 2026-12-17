# Real-time Crypto Streaming Data Pipeline

> **Status: work in progress (Phase 2 of 7: producer).** The Spark jobs and
> dashboard are added in later phases. The full README is
> written in Phase 7.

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

### Tests

Tests run in a Python 3.11 container, so the host Python version does not matter.

```bash
make test-unit          # no running stack needed
make test-integration   # needs `make up`
make lint
```

## License

MIT
