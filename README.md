# Real-time Crypto Streaming Data Pipeline

A streaming data pipeline that ingests live BTC/USDT, ETH/USDT and SOL/USDT
trades from the Binance WebSocket API and processes them with Kafka (KRaft)
and PySpark Structured Streaming. Raw events land in a MinIO data lake as
Parquet. 1-minute and 5-minute OHLCV bars are upserted into PostgreSQL. A
provisioned Grafana dashboard shows market data and pipeline health.

Everything runs locally with Docker Compose on arm64 (Apple Silicon) and amd64.
The pipeline is verified against an external source of truth: closed windows
are compared with Binance's official klines, and the bars are recomputed from
the raw lake after fault injection.

![Grafana dashboard: BTCUSDT 1-minute candlesticks, data freshness per symbol, quote volume and streaming query health](docs/images/dashboard-overview.png)

*The provisioned Grafana dashboard on live Binance data (2026-12-18, last hour,
UTC). The full dashboard is shown in [Dashboard](#dashboard).*

- [Objectives](#objectives)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Data flow](#data-flow)
- [Data schema](#data-schema)
- [Kafka topic design](#kafka-topic-design)
- [Repository structure](#repository-structure)
- [Installation and running](#installation-and-running)
- [Dashboard](#dashboard)
- [Testing](#testing)
- [Reliability mechanisms](#reliability-mechanisms)
- [Technical challenges and solutions](#technical-challenges-and-solutions)
- [Performance benchmark](#performance-benchmark)
- [Known limitations](#known-limitations)
- [Future improvements](#future-improvements)

Design rationale (Kafka, Spark, event time, offsets, watermarks, checkpoints,
delivery semantics, idempotency, lake partitioning, trade-offs):
[docs/architecture.md](docs/architecture.md). Measured results:
[docs/benchmarks.md](docs/benchmarks.md).

## Objectives

**Business:** turn the raw trade stream into OHLCV bars (open, high, low,
close, volume, quote volume, VWAP, trade count) that a dashboard can show
within seconds, and keep every raw trade for later analysis or reprocessing.

**Technical:**

- Event-time processing with late-data handling and bounded state.
- Deduplication on `(symbol, trade_id)`.
- Exact, deterministic results: the same input always gives the same bars.
- Recovery from crashes of any component without losing or double counting
  data in the final tables, and honest documentation of each hop's delivery
  guarantee.
- Observability: throughput, latency, freshness, lag and query health.
- Reproducible: pinned versions, one command to start, automated tests and CI.

## Architecture

```mermaid
flowchart LR
    A[Binance WebSocket] -->|trade events| B[Python producer]
    B -->|key = symbol| C[(Kafka<br/>crypto.trades.raw)]
    B -. unparseable .-> D[(Kafka<br/>crypto.trades.dlq)]
    C --> E[PySpark Structured Streaming]
    E -. failed validation .-> D
    E -->|raw trades, Parquet| F[(MinIO data lake)]
    E -->|1m / 5m OHLCV, UPSERT| G[(PostgreSQL)]
    E -->|query progress metrics| G
    G --> H[Grafana]
```

The Spark job runs four independent streaming queries, each with its own
trigger and checkpoint:

| Query | Output | Trigger |
|---|---|---|
| `dlq_invalid_trades` | records that fail validation -> Kafka DLQ | 30 s |
| `raw_trades_to_lake` | every valid trade -> Parquet in MinIO | 5 min |
| `ohlcv_1m` | 1-minute bars -> PostgreSQL | 10 s |
| `ohlcv_5m` | 5-minute bars -> PostgreSQL | 10 s |

## Technology stack

| Component | Version | Why |
|---|---|---|
| Python | 3.11 (`python:3.11.18-slim-bookworm`) | Producer, Spark job, tests |
| Kafka | `apache/kafka:4.3.2`, KRaft | Durable buffer between source and processing; replay after outages; several independent consumers. KRaft: ZooKeeper was removed in Kafka 4.0 |
| confluent-kafka | 2.16.2 | librdkafka client: idempotent producer, delivery callbacks |
| websockets | 17.4 | asyncio WebSocket client |
| PySpark | 3.5.9 (Scala 2.12, Java 17) | Event-time windows, watermarks, stateful dedup, checkpointed recovery, same code for batch and stream |
| Spark connectors | `spark-sql-kafka-0-10_2.12:3.5.9`, `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262` | Kafka source/sink, S3A for MinIO; jars pinned with SHA-256 |
| MinIO | `RELEASE.2025-10-15T17-29-55Z`, built from source | S3-compatible object storage on a laptop. MinIO stopped publishing community images in 2025, so the image is built from the tagged source |
| PostgreSQL | `postgres:16.16-alpine` | Transactional UPSERT target for aggregates; native Grafana datasource |
| Grafana | `grafana/grafana:12.4.17` | Dashboards provisioned as code |
| psycopg | 3.3.10 | Postgres client in the Spark driver |
| pytest / ruff | 9.2.0 / 0.17.7 | Tests and linting |

## Data flow

1. **Producer** (`producer/`) subscribes to `<symbol>@trade` streams over one
   combined WebSocket. Each message is parsed and validated (types, positive
   decimals, known symbol, plausible timestamps). Valid trades are
   produced to `crypto.trades.raw` with the symbol as key. Unparseable
   messages go to the DLQ with the original payload. The producer reconnects
   with exponential backoff and jitter, and flushes Kafka on SIGTERM.
2. **Spark** (`spark/`) reads the topic with an explicit schema. Records
   that fail validation go to the DLQ, tagged with their Kafka
   partition and offset.
3. Valid trades are written **as they are** (duplicates included) to the
   raw lake, partitioned by event date, hour and symbol.
4. For the bars, trades are deduplicated on `(symbol, trade_id)` within a
   1-minute watermark and aggregated into tumbling 1m and 5m event-time windows.
5. Every micro-batch UPSERTs the changed windows into `ohlcv_metrics` in one
   transaction, together with a row in `sink_commit_metrics`.
6. A `StreamingQueryListener` writes every batch's progress (rows, rates,
   duration, Kafka lag, watermark, state size, DLQ count) to
   `streaming_query_metrics` from a background thread.
7. **Grafana** reads all three tables with a read-only role.

## Data schema

**Kafka message** (`crypto.trades.raw`, JSON, key = symbol). Prices and
quantities stay decimal strings, so no value passes through a float:

```json
{"symbol": "BTCUSDT", "trade_id": 5123456789, "price": "65000.01", "quantity": "0.0012",
 "event_time_ms": 1797500000123, "trade_time_ms": 1797500000120, "is_buyer_maker": false,
 "ingestion_time_ms": 1797500000180, "source": "binance", "schema_version": 1}
```

**DLQ message** (`crypto.trades.dlq`): `{stage, error, failed_at_ms, raw_payload}`.
Spark's entries also carry the source `kafka_partition` and `kafka_offset`.

**Raw lake** (`s3a://crypto-lake/raw/trades/`, Parquet, zstd):

| Column | Type | Notes |
|---|---|---|
| `trade_id` | bigint | Binance trade id, unique per symbol |
| `price`, `quantity` | decimal(18,8) | price x quantity fits decimal(37,16) |
| `trade_time` | timestamp | event time (windows, partitions) |
| `event_time`, `ingestion_time`, `kafka_timestamp` | timestamp | exchange send time, producer receive time, Kafka append time |
| `is_buyer_maker`, `source`, `schema_version` | boolean, string, int | |
| `kafka_partition`, `kafka_offset` | int, bigint | lineage, exactly-once check |
| `trade_date`, `trade_hour`, `symbol` | partition columns | from `trade_time` in UTC |

**PostgreSQL** (`database/initdb/01_schema.sql`):

| Table | Key | Content |
|---|---|---|
| `ohlcv_metrics` | `(symbol, window_size, window_start)` | open, high, low, close, avg price, VWAP (numeric(24,8)), volume, quote volume, trade count, first/last trade id, last trade time, Spark batch id. CHECK constraints: window size in (1m, 5m), low <= open/close/VWAP <= high, positive volumes |
| `streaming_query_metrics` | `(query_id, batch_id)` | one row per micro-batch of every query |
| `sink_commit_metrics` | `(query_name, batch_id)` | commit time and newest trade per Postgres batch; `attempts` counts replays |

Roles: `spark_writer` (SELECT, INSERT, UPDATE on the three tables, no DELETE,
no DDL) and `grafana_reader` (SELECT only).

## Kafka topic design

| Topic | Partitions | Retention | Key | Why |
|---|---|---|---|---|
| `crypto.trades.raw` | 6 | 24 h | symbol | Per-symbol ordering. With 3 partitions murmur2 put two of the three symbols on one partition; with 6 they spread over partitions 2, 5, 3. 24 h covers a Spark outage; the lake is the long-term store |
| `crypto.trades.dlq` | 1 | 7 days | none | Low volume; kept longer for inspection and replay |

- Topics are created by `scripts/create_topics.sh`. Automatic topic creation
  is disabled, so a typo in a topic name fails instead of creating a topic.
- Producer: `enable.idempotence=true`, `acks=all`, lz4 compression,
  `linger.ms=20`, `partitioner=murmur2_random` (same placement as Java
  clients; librdkafka's default is CRC32).
- Spark stores offsets in its checkpoints, not in a consumer group, and
  reports lag through query progress.

## Repository structure

```
├── producer/                 Binance WebSocket -> Kafka producer
│   ├── websocket_client.py   reconnecting stream with backoff and jitter
│   ├── kafka_producer.py     idempotent producer, delivery stats
│   ├── schemas.py            parsing and validation, DLQ envelope
│   ├── sample_generator.py   deterministic offline source
│   └── main.py               wiring, health heartbeat, graceful shutdown
├── spark/
│   ├── transformations/      schema, parsing/validation, dedup, OHLCV
│   ├── sinks/                Kafka DLQ, Parquet lake, Postgres UPSERT, query metrics
│   ├── jobs/                 streaming job, progress listener
│   └── config/               settings from environment variables
├── database/initdb/          schema and roles (run on the first Postgres start)
├── grafana/                  provisioned datasource and dashboard JSON
├── infra/minio/              MinIO and mc built from source
├── scripts/                  topic/bucket setup, health checks, verification,
│                             reconciliation, failure tests
├── benchmarks/               benchmark script (results are not committed)
├── tests/
│   ├── unit/                 no Docker services needed
│   ├── spark/                Spark transformations and streaming semantics
│   └── integration/          against the running Kafka and Postgres
├── docs/                     architecture.md, benchmarks.md
├── .github/workflows/ci.yml
├── docker-compose.yml
├── Makefile
└── .env.example
```

## Installation and running

Requirements: Docker with Compose v2, about 4 GB of memory for Docker, `make`,
and Python 3 on the host for the failure-test and benchmark scripts (standard
library only). Every other tool runs in containers.

```bash
make env     # creates .env from .env.example; change the passwords in it
make up      # builds images (the MinIO build takes a few minutes the first time) and starts the stack
make check   # health, topics, bucket, tables, roles and the Grafana datasource
```

`make up` starts eight containers. `kafka-init` and `minio-init` are one-shot
jobs that create the topics, the bucket and the Spark access policy. All
host ports are bound to 127.0.0.1:

| Service | Address |
|---|---|
| Grafana | http://localhost:3001 |
| Spark UI | http://localhost:4040 |
| MinIO console | http://localhost:9001 |
| PostgreSQL | `localhost:15432` |
| Kafka (from the host) | `localhost:9094` |

All configuration is in `.env` (see the comments in `.env.example`). No
credential is hardcoded.

**Commands**

```bash
make help              # all targets
make logs s=producer   # JSON logs of one service (producer, spark, ...)
make consume n=5       # latest messages of the trades topic, with key and partition
make dlq               # dead-letter messages
make lake-ls           # Parquet files in MinIO
make lake-stats        # read the lake back: rows, files, duplicates, trade-id gaps
make verify-binance    # compare closed windows in Postgres with Binance klines (minutes=30)
make reconcile         # recompute closed windows from the lake, compare with Postgres
make down              # stop, keep data
make reset             # stop and delete all volumes
```

**Offline mode.** Binance blocks some regions (US IP addresses get HTTP 451),
and tests need repeatable input. `PRODUCER_SOURCE=sample` replaces the
WebSocket with a seeded generator that speaks the same message format and
injects duplicates, late events and invalid messages:

```bash
make reset
PRODUCER_SOURCE=sample make up
```

Do not mix sample and live data in one stack: both use the same symbols.

## Dashboard

Grafana at http://localhost:3001 (admin credentials from `.env`), dashboard
**Crypto Pipeline / Crypto Streaming Pipeline**. The datasource and dashboard
are provisioned from `grafana/provisioning/` and
`grafana/dashboards/crypto-pipeline.json`. Grafana connects as the read-only
`grafana_reader`.

Filters: **symbol**, **window size** (1m/5m) and **streaming query**.

| Section | Panels |
|---|---|
| Market | candlesticks with volume, latest bar (close, VWAP, trades, quote volume), quote volume per window for all symbols |
| Freshness | age of the newest trade in Postgres per symbol |
| Health | query status table (UP / STALE / NO BASELINE, seconds since the last batch, restarts), replayed batches |
| Latency | newest trade -> Postgres commit, per batch and p50/p95/max |
| Throughput | input rows/s, rows per batch, batch duration |
| Streaming internals | Kafka lag, watermark delay, late rows dropped, DLQ count, state store size |

![All panels of the Grafana dashboard: market data, query status, latency, Kafka lag, throughput, batch duration, watermark delay, late rows, DLQ count, state size and rows per batch](docs/images/dashboard-full.png)

Every panel has a description (the (i) icon) of what its number measures and
what it misses. The latency and Kafka lag panels cannot show an outage,
because nothing is written while Spark is down. Freshness and the query
status table do show it. `make check-dashboard` runs every panel query
through Grafana's API and fails on errors or empty results.

## Testing

| Suite | Command | Needs | Covers |
|---|---|---|---|
| Unit | `make test-unit` | Docker only | parsing and validation, config, backoff, WebSocket reconnects against a local server, producer stats, sample generator, Postgres writer retries, metrics writer |
| Spark | `make test-spark` | Spark image | validation and the valid/invalid split, exact decimals, OHLC determinism, dedup, watermark and late data, update mode, restart from checkpoint, lake layout and partition pruning |
| Integration | `make test-integration` | running stack | producer -> Kafka round trip on temporary topics, Java-compatible partitioning, UPSERT idempotency and transaction rollback in scratch schemas |
| Reconciliation | `make reconcile` | running stack | lake vs. Postgres, column by column, plus no duplicated Kafka offsets in the lake |
| External check | `make verify-binance` | live mode | Postgres vs. Binance klines |
| Failure tests | `make failure-test` | running stack | kill Spark, freeze Postgres, stop Kafka and MinIO, then reconcile |
| Dashboard | `make check-dashboard` | running stack | every panel query returns data |

Tests run in Python 3.11 containers, so the host Python version does not
matter. Integration tests use temporary topics and scratch schemas and never
touch the pipeline's own data.

**CI** (`.github/workflows/ci.yml`, on push and pull request): lint, unit
tests, Spark tests in the Spark image, an end-to-end job that starts the whole
stack with the sample source and runs `make check`, the integration tests,
`make reconcile`, `make check-dashboard` and `make failure-test`, and arm64
builds of the producer and Spark images under QEMU. CI uses the sample source
because GitHub-hosted runners are in the US, where Binance answers HTTP 451.

## Reliability mechanisms

| Failure | Mechanism |
|---|---|
| WebSocket drops | Reconnect with exponential backoff (1 s to 60 s, equal jitter). Gaps cannot be recovered from the WebSocket; `make verify-binance` reports them as `incomplete` |
| Kafka unavailable | Idempotent producer retries for up to 120 s with a bounded buffer; the producer health check only passes on confirmed deliveries |
| Spark crash | `restart: on-failure`; every query resumes from its checkpoint and replays the uncommitted batch with the same offsets and state |
| Postgres outage | 3 connection attempts with backoff inside `foreachBatch`; after that the job exits non-zero, restarts and replays |
| Duplicate trades | `dropDuplicatesWithinWatermark` on `(symbol, trade_id)` |
| Late trades | 1-minute watermark; later trades are kept in the lake but not in the bars |
| Invalid records | Rejected at the producer or in Spark, sent to the DLQ with the original payload and the reason |
| Replayed batches | Idempotent UPSERT, one transaction per batch, replays counted in `sink_commit_metrics.attempts` |
| Partial lake writes | File sink metadata log: readers ignore files of failed attempts |
| Long outage | Kafka keeps 24 h; `maxOffsetsPerTrigger` bounds each catch-up batch |
| Leaked credentials | Separate least-privilege accounts for Spark (Postgres and MinIO) and Grafana; ports bound to localhost |

Delivery guarantees per hop are listed in
[docs/architecture.md](docs/architecture.md#delivery-semantics). The pipeline
is **not** end-to-end exactly-once: the WebSocket is at-most-once, and
Postgres gets at-least-once delivery with an idempotent result.

## Technical challenges and solutions

| Challenge | Solution |
|---|---|
| After the laptop slept, the Docker VM clock was ~20 min behind and a "timestamp in the future" check sent 2,306 real trades to the DLQ (found in a live run) | Validate exchange timestamps against each other, not the local clock; count and log trades ahead of the local clock |
| Float rounding would make VWAP and volumes drift | Decimal strings in Kafka, `decimal(18,8)` in Spark, `NUMERIC` in Postgres; results match Binance klines exactly |
| `first()`/`last()` depend on row arrival order | Open/close from `min/max` of `(trade_time, trade_id, price)` structs |
| librdkafka hashes keys with CRC32, Java with murmur2 | `partitioner=murmur2_random`, checked against a Java murmur2 implementation in an integration test |
| Two of three symbols on one partition with 3 partitions | 6 partitions, verified placement |
| No official MinIO images any more | Multi-stage build from the tagged source |
| Maven Central answered CI runners with HTTP 429, failing the Spark image build | `make spark-jars` downloads the jars once into `spark/jar-cache/` (checksummed, with backoff and a fallback to Google's Maven Central mirror); CI restores that directory from the Actions cache and the build copies jars from it |
| Kafka lag is not in a consumer group | Read `maxOffsetsBehindLatest` from query progress; document that it stays 0 during outages and use freshness for those |
| A shared `maxOffsetsPerTrigger` capped the 5-minute lake query at 333 rows/s (found by the benchmark) | Separate `LAKE_MAX_OFFSETS_PER_TRIGGER`; rule: cap > peak rate x trigger interval |
| A failed query left the job running with exit code 0 | Catch `StreamingQueryException`, exit 1, let Docker restart the job from its checkpoints |
| Integration tests wrote fake trades into the real topic | Temporary topics and scratch schemas per test run |
| MinIO policy check matched the user name instead of the policy | Exact `^PolicyName:` match; `make check` now proves the Spark key cannot create buckets |
| Proving the output is correct, not just "plausible" | Compare with Binance klines, recompute from the raw lake, and do both after fault injection |

## Performance benchmark

**Method** (`make bench`, [benchmarks/run_benchmark.py](benchmarks/run_benchmark.py)):
the sample producer runs at fixed target rates (40 s warm-up, 180 s
measurement). Throughput comes from Kafka end offsets. Batch duration, lag
and latency come from the metric tables the pipeline writes. A catch-up test
stops Spark for 5 minutes and measures the time to work through the backlog.

**Results** on one laptop (Apple Silicon, Docker with 10 CPUs and 7.7 GiB),
`ohlcv_1m` query:

| Target rate | Produced | Spark read | Batch p95 | Kafka lag | Newest trade -> Postgres p95 |
|---|---|---|---|---|---|
| 500/s | 498/s | 495/s | 324 ms | 0 | 0.31 s |
| 2,000/s | 1,990/s | 1,981/s | 439 ms | 0 | 0.43 s |
| 5,000/s | 4,975/s | 4,953/s | 781 ms | 0 | 0.79 s |

- Catch-up: a 598,703-message backlog (5 minutes at 2,000/s) was processed
  67 s after `docker start`, including JVM start-up.
- The pipeline's maximum rate was not reached: the single-process sample
  producer was only run up to 5,000/s.
- Failure tests (live data, 60 s outages of Spark, Postgres, Kafka and MinIO):
  every query was running again 6-28 s after the component came back. 135/135
  windows matched between lake and Postgres, and 36/36 matched Binance klines.

Details, environment and the full failure-test runs: [docs/benchmarks.md](docs/benchmarks.md).

## Known limitations

- **Single Kafka broker, replication factor 1**: a broker disk loss loses
  data. Spark runs in `local[*]` in one container and only scales vertically.
- **The source is at-most-once**: trades sent while the WebSocket reconnects
  are not recovered (no REST backfill).
- **Small files** in the lake (about 4-75 KiB at live volumes); no compaction.
- **Checkpoints on a local Docker volume**, tied to one host.
- **Trades later than the 1-minute watermark** are missing from the bars
  (they are in the lake).
- **No alerting**; Grafana only displays. Metric tables have no retention job.
- **Schema changes** are applied only by the initdb scripts on an empty
  volume; there is no migration tool.
- **Clocks inside Docker Desktop** can fall behind after the host sleeps.
  Bars use Binance's timestamps and stay correct, but `ingestion_time`,
  Kafka timestamps and the freshness and latency panels use the local clock
  and are off until it resyncs. The producer counts such trades
  (`clock_behind`).
- **Secrets in `.env`**, no TLS between services: acceptable for a local
  project, not for production.
- Benchmarks come from one laptop and a producer that tops out before the
  pipeline does.

## Future improvements

- Three Kafka brokers with replication factor 3 and `min.insync.replicas=2`.
- Backfill gaps after a reconnect from the Binance REST API (`aggTrades`).
- Delta Lake or Apache Iceberg for the lake: ACID commits, compaction, time travel.
- A silver layer (deduplicated, typed trades) between the raw lake and the bars.
- Schema Registry with Avro or Protobuf instead of JSON.
- Grafana alerting on freshness and query status; retention for metric tables.
- Schema migrations with Alembic or Flyway.
- Run Spark on a cluster (standalone or Kubernetes) with checkpoints on a
  filesystem that supports atomic renames.

## License

MIT
