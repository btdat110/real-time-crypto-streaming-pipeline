# Architecture

This document explains the design decisions behind the pipeline: why each
component is there, which streaming concepts it relies on, and what each part
does and does not guarantee. Measured results are in
[benchmarks.md](benchmarks.md).

```mermaid
flowchart LR
    WS[Binance WebSocket<br/>trade streams] --> P[Producer<br/>Python, asyncio]
    P -->|key = symbol<br/>idempotent, acks=all| T[(crypto.trades.raw<br/>6 partitions, 24 h)]
    P -.->|unparseable| DLQ[(crypto.trades.dlq<br/>1 partition, 7 days)]

    subgraph Spark[Spark Structured Streaming, one driver]
        direction TB
        Q1[dlq_invalid_trades<br/>trigger 30 s]
        Q2[raw_trades_to_lake<br/>trigger 5 min]
        Q3[ohlcv_1m<br/>trigger 10 s]
        Q4[ohlcv_5m<br/>trigger 10 s]
        LS[Query listener<br/>progress of all queries]
    end

    T --> Q1 & Q2 & Q3 & Q4
    Q1 -.->|failed validation| DLQ
    Q2 -->|Parquet, append| L[(MinIO<br/>raw/trades/date/hour/symbol)]
    Q3 & Q4 -->|UPSERT per micro-batch| PG[(PostgreSQL<br/>ohlcv_metrics)]
    LS -->|one row per batch| M[(PostgreSQL<br/>streaming_query_metrics)]
    PG & M --> G[Grafana]
```

## Why Kafka

The WebSocket gives a live stream and nothing else: a trade that was not
received while a consumer was down is gone. Kafka sits between the source and
the processing so the two can fail independently.

- **Buffer and replay.** The producer only has to get a trade into Kafka.
  If Spark is down for five minutes, the trades wait in the topic (24 h
  retention) and Spark reads them when it comes back. The benchmark measured
  this: a 598,703-message backlog was processed 67 s after Spark restarted.
- **Several independent readers.** The lake, the 1-minute bars, the
  5-minute bars and the validation query each read the same topic at their
  own pace, with their own offsets. A slow lake write does not delay the bars.
- **Ordering where it matters.** Messages are keyed by symbol, so all trades
  of one symbol are in one partition, in the order the producer sent them.

KRaft mode (no ZooKeeper) is used because ZooKeeper was removed in Kafka 4.0.
The cluster is a single broker with replication factor 1: enough to show the
concepts on a laptop, not fault tolerant (see the README's limitations).

## Why Spark Structured Streaming

The processing needs event-time windows, deduplication, late-data handling
with bounded state, and recovery after a crash without double counting.
Structured Streaming provides all of these on top of the DataFrame API, so
the same transformation code (`spark/transformations/`) runs in the
streaming job, in the batch reconciliation script and in the tests.

Alternatives considered:

| Option | Why not here |
|---|---|
| Plain Python consumer | Windows, watermarks, state cleanup and checkpointing would all have to be written by hand. |
| Kafka Streams / ksqlDB | JVM or SQL-only; the project is Python-first, and the lake write would need another tool. |
| Apache Flink | Lower latency and per-record processing, but a larger operational footprint; a 10 s micro-batch is fine for 1-minute bars. |

Micro-batches add latency (a trigger interval of 10 s, plus about 0.3-0.8 s of
processing in the benchmark). For OHLCV bars that close every minute this is
acceptable; for order-book reaction times it would not be.

## Event time vs. processing time

- **Event time** is when the trade happened on the exchange (`trade_time`,
  Binance field `T`).
- **Processing time** is when Spark handles the record.

Bars are computed on event time. A trade from 10:00:59.900 that reaches Spark
at 10:01:00.300 still belongs to the 10:00 bar. With processing-time windows,
the bars would change with network delays, Spark restarts and backlog, and
the same input would give different results on every run. Event-time bars
are what makes the output reproducible: `make verify-binance` compares them
exactly with Binance's own klines, and `make reconcile` recomputes them from
the lake and gets the same values.

The producer also records `ingestion_time` (when it received the message) and
Kafka adds `kafka_timestamp`. They are stored in the lake to measure delays,
never used for windowing.

## Kafka partitions and offsets

`crypto.trades.raw` has 6 partitions. The partition is
`murmur2(key) % partitions` with the symbol as key:

- All trades of a symbol go to one partition, so their order is preserved.
- With 3 partitions, murmur2 put BTCUSDT and ETHUSDT on the same partition and
  left one empty. With 6, the three symbols land on partitions 2, 5 and 3.
- The producer uses librdkafka's `murmur2_random` partitioner. librdkafka's
  default is CRC32, which would place keys differently from Java clients.

An **offset** is the position of a message in its partition. Spark keeps the
offsets it has processed in its **checkpoint**, not in a Kafka consumer group.
Consequences:

- `kafka-consumer-groups.sh` cannot show Spark's lag. The job reads it from
  Spark's own progress (`maxOffsetsBehindLatest`) and stores it per batch.
- That metric is measured after Spark has planned the batch: it is non-zero
  only when `maxOffsetsPerTrigger` caps a batch. During an outage nothing is
  reported, and the first batch after a restart reads everything (if under
  the cap), so the lag stays 0. Freshness (`now() - newest trade`) is what
  shows an outage.
- `maxOffsetsPerTrigger` caps memory during catch-up, but it is also a
  throughput ceiling: cap / trigger interval. The benchmark found that a cap
  shared by all queries limited the 5-minute lake query to 333 rows/s. The lake
  query now has its own cap.

## Watermarking

A watermark tells Spark how long to wait for late events:
`watermark = max event time seen so far - 1 minute`.

- A window is final once the watermark passes its end. Until then, every
  late trade still updates it.
- State older than the watermark is dropped: dedup keys and closed windows
  do not accumulate forever. The dashboard's state-size panel shows whether
  it stays flat.
- A trade older than the watermark is **dropped from the bars**. It is still
  in the raw lake, because the lake query has no watermark.

The delay is a trade-off between completeness and latency/memory. Binance
trades arrive within a second or two, so 1 minute is generous.

A single far-future timestamp would move the watermark ahead and make real
trades "late". The producer does **not** guard against this by comparing with
its own clock. An earlier version did, and a live run showed why that is
wrong: after the laptop slept, the Docker VM clock fell 16-21 minutes behind,
and the check rejected 2,306 real trades to the DLQ. Binance's timestamps are
the event time, so the producer now only checks them against each other
(`trade_time` may not be more than 1 minute after `event_time`), and counts
trades that are ahead of the local clock (`clock_behind` in the producer
stats) so the skew is visible.

Deduplication uses `dropDuplicatesWithinWatermark(["symbol", "trade_id"])`:
a key is remembered until the watermark passes the event time of the first
copy. A copy arriving later than that would be dropped by the window
aggregation anyway.

## Checkpointing

Each streaming query has its own checkpoint directory with:

- `offsets/N`: the Kafka offsets batch N will read, written **before** the batch runs;
- `commits/N`: written **after** the batch finished writing to its sink;
- `state/`: the state stores (dedup keys, open windows) per batch.

On restart, Spark finds the last batch with an offsets entry but no commit,
and runs it again with **the same offsets and the same state**. So a replayed
batch produces the same output as the original attempt. That property is what
makes the idempotent sinks below work.

Design choices:

- One checkpoint per query: two queries sharing one would overwrite each
  other's offsets.
- Checkpoints live on a Docker volume, not in MinIO. Checkpointing relies on
  atomic rename, and S3-style object stores do not have one.
- `spark.sql.shuffle.partitions=6` is written into the checkpoint by the first
  run and cannot change afterwards without a new checkpoint.

## Delivery semantics

Each hop has its own guarantee. Together they are **not** end-to-end
exactly-once, and the project does not claim that.

| Hop | Guarantee | Mechanism |
|---|---|---|
| Binance -> producer | **At most once** | A WebSocket has no replay. Trades sent while the producer reconnects are lost. `make verify-binance` reports such windows as `incomplete`. |
| Producer -> Kafka | No duplicates from retries within a producer session | Idempotent producer (`enable.idempotence`, `acks=all`). A producer restart can still resend. |
| Kafka -> lake | **Exactly once for readers that use the sink's metadata** | The file sink writes files, then records them in `_spark_metadata` for the batch. Spark readers only see files in that log, so files of a failed attempt are ignored. Verified: 0 Kafka offsets stored twice after crashes. A reader that lists the bucket directly can see orphan files. |
| Kafka -> Postgres | **At least once delivery, idempotent result** | `foreachBatch` can run a batch twice (crash after the Postgres commit, before the checkpoint commit). The UPSERT writes the same values again. |
| Kafka -> DLQ | At least once | Kafka sink; a replayed batch can write an invalid record twice. |

"Effectively once" for Postgres means: the **table contents** are as if every
batch had been applied once. Side effects outside the table (for example a
notification per batch) would happen twice.

## Idempotency

An operation is idempotent if applying it twice gives the same result as
applying it once. The pipeline makes each write idempotent instead of trying
to prevent duplicates everywhere:

- **Bars:** primary key `(symbol, window_size, window_start)` and
  `INSERT ... ON CONFLICT DO UPDATE SET col = EXCLUDED.col`. The update
  **replaces** values. In `update` output mode Spark sends the full current
  state of a window, not a delta, so `trade_count = trade_count + EXCLUDED`
  would double count on every update and on every replay.
- **One transaction per micro-batch:** the bars and the batch's commit
  metrics are written in one transaction, so a batch is either fully visible
  or not at all. A CHECK violation rolls back the whole batch (integration
  test).
- **Replays are counted:** `sink_commit_metrics.attempts` increments when a
  batch is committed again, so at-least-once delivery is visible on the
  dashboard instead of being hidden.
- **Query metrics:** keyed by `(query_id, batch_id)`; a re-run batch overwrites
  its row.
- **Deterministic results:** open and close use `min/max` over
  `(trade_time, trade_id, price)` structs, not `first()/last()`, whose result
  depends on the order rows arrive. Prices are `decimal(18,8)` from end to
  end, and VWAP is `sum(price * qty) / sum(qty)` in exact decimals. A replay
  therefore produces bit-identical values, which `make reconcile` checks
  column by column.

## Data lake partitioning

Raw trades are stored as zstd-compressed Parquet under:

```
s3a://crypto-lake/raw/trades/trade_date=2026-12-17/trade_hour=11/symbol=BTCUSDT/part-....parquet
```

- **Event-time partitions** (`trade_date`, `trade_hour` from `trade_time`, UTC):
  a query for "BTC between 10:00 and 12:00" reads only those directories. A
  test checks that the filter appears as `PartitionFilters` in the physical
  plan.
- **Symbol last:** most analyses are per time range first; with three
  symbols the extra level costs little.
- **Raw means raw:** the lake keeps duplicates and late trades. It is the
  replayable source of truth; cleaning happens downstream (here, in the bar
  queries; in a larger setup, a silver table).
- Kafka partition and offset are stored with every row for lineage and for
  the exactly-once check.

**Small files.** Every lake batch writes at least one file per
`date/hour/symbol` it touches. At live volumes the measured files were about
4-75 KiB, far below the 128 MB-1 GB that readers handle best. The 5-minute
trigger is a compromise between file size and how fresh the lake is. A daily
compaction job, or a table format such as Delta Lake or Apache Iceberg (which
also add ACID commits and time travel), is the next step; it is not
implemented.

## Architecture trade-offs

| Decision | Gain | Cost |
|---|---|---|
| Micro-batches (10 s) instead of record-at-a-time | Simple exactly-once state handling, batch-friendly sinks | Seconds of latency |
| Separate streaming queries per output | Independent triggers and failure handling; the lake can write rarely, bars often | Kafka is read four times |
| Lake trigger 5 min | Fewer, larger files | Lake is up to ~5 min behind |
| Watermark 1 min | Bars correct for normal delays; bounded state | Bars wait 1 min to be final; later trades only in the lake |
| `update` output mode + UPSERT | Dashboard sees open windows within seconds | Each window is written many times |
| Decimals instead of doubles | Exact VWAP and volumes, reproducible results | More bytes, slower arithmetic |
| Postgres for aggregates | Simple, transactional, Grafana-native | Not designed for high-cardinality time series at scale |
| Single Kafka broker, Spark `local[*]` | Runs on a laptop | No broker fault tolerance; vertical scaling only |
| Checkpoints on a local volume | Atomic renames, simple | Tied to one host |
| Least-privilege roles (Spark writer, Grafana reader, MinIO bucket policy) | A leaked credential can do little | More setup scripts |
