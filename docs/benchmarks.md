# Benchmarks and failure tests

All numbers on this page were measured on one machine on 2026-12-17 with the
scripts in this repository. They describe this machine and this configuration
only, not a general capacity of the design. Re-run them with:

```bash
PRODUCER_SOURCE=sample make up
make bench args="--rates 500,2000,5000"
make failure-test
```

## Environment

| | |
|---|---|
| Host | macOS, Apple Silicon (arm64), Docker Desktop with 10 CPUs and 7.7 GiB of memory |
| Kafka | single broker (KRaft), `crypto.trades.raw` with 6 partitions |
| Spark | `local[*]` in one container, `mem_limit: 3g`, driver 2g, 6 shuffle partitions |
| Triggers | bars every 10 s; lake every 30 s for these runs (default 5 min) |
| Batch caps | `KAFKA_MAX_OFFSETS_PER_TRIGGER=100000`, `LAKE_MAX_OFFSETS_PER_TRIGGER=1500000` |
| Source | sample generator (live Binance traffic is only ~50-100 trades/s) |

## Sustained load

The producer runs at a target rate for 40 s of warm-up plus 180 s of
measurement. "Produced" comes from Kafka end offsets, everything else from
the metric tables the pipeline writes (`streaming_query_metrics`,
`sink_commit_metrics`). Values are for the `ohlcv_1m` query.

| Target/s | Produced/s | Spark read/s | Batch duration p50 / p95 / max | Max Kafka lag | Newest trade -> Postgres p50 / p95 / max |
|---|---|---|---|---|---|
| 500 | 498 | 495 | 242 / 324 / 420 ms | 0 | 0.24 / 0.31 / 0.41 s |
| 2,000 | 1,990 | 1,981 | 268 / 439 / 512 ms | 0 | 0.26 / 0.43 / 0.49 s |
| 5,000 | 4,975 | 4,953 | 460 / 781 / 1,017 ms | 0 | 0.46 / 0.79 / 1.01 s |

18 batches of `ohlcv_1m` per rate. Raw JSON and Markdown of each run are
written to `benchmarks/results/` (not committed).

What this shows:

- Up to 5,000 trades/s the bar queries keep up with a 10 s trigger: a batch
  takes under 0.8 s at p95 (1.0 s max), about a tenth of the interval.
  The maximum rate was not found: the single-process sample producer was
  run up to 5,000/s and the pipeline was not the bottleneck at that rate.
- Latency is the age of the newest trade of a batch when Postgres commits
  it, so it is a lower bound (see the dashboard panel description). It grows
  with batch duration, not with the trigger interval.

## Configuration bug found by the benchmark

The first run at 5,000 trades/s showed the lake query falling behind (Kafka
lag up to 115,022) while the bar queries had lag 0. The lake query read
exactly 599,992 rows in 180 s: 3,333 rows/s = 100,000 per 30 s trigger. All
queries shared `maxOffsetsPerTrigger=100000`, and a capped query reads at most
cap / trigger interval per second. With the default 5-minute lake trigger the
ceiling was 333 rows/s, which live traffic never reached, so nothing had
shown it.

The lake query now has its own cap (`LAKE_MAX_OFFSETS_PER_TRIGGER`, default
1,500,000 = 5,000/s at a 5-minute trigger). Re-run at 5,000 trades/s: the lake
read 895,471 rows in 180 s (4,975/s) with lag 0. Rule: a cap must be above
peak rate x trigger interval; it exists only to bound memory while catching up.

## Catch-up after downtime

Spark was stopped for 300 s while the producer kept writing 2,000 trades/s.

| | |
|---|---|
| Backlog when Spark restarted | 598,703 messages |
| Time from `docker start` until `ohlcv_1m` had lag 0 and normal batch sizes | 67 s (includes JVM and query start) |
| Batches during catch-up | 8, capped at 100,000 messages each |
| Largest batch duration | 3.5 s |
| Max Kafka lag reported | 170,936 |

During catch-up the batches are capped, so the Kafka lag metric shows the
backlog; in normal operation it stays 0 even right after an outage, because a
single batch can take all pending data.

## Failure tests

`make failure-test` breaks one component at a time while data flows, waits
until every query runs batches again, then reconciles the raw lake with
Postgres (`make reconcile`).

Run 1, live Binance data, 60 s outages, lake trigger 30 s:

| Scenario | Recovered after | Spark restarted |
|---|---|---|
| SIGKILL of the Spark JVM | 28 s | yes (Docker `restart: on-failure`) |
| Postgres frozen (`docker pause`) | 28 s after unpause | yes: the foreachBatch retries (about 36 s) ran out |
| Kafka broker stopped | 6 s after the broker was healthy | no |
| MinIO stopped | 12 s after MinIO was healthy | no: the lake batch that ran during the outage did not fail (S3A retries its requests) |

Reconciliation afterwards: 114/114 1-minute and 21/21 5-minute windows equal
column by column, 0 Kafka offsets stored twice in the lake. Because the lake
and Postgres could in principle lose the same trades, the period was also
compared with Binance klines (`make verify-binance`): 36/36 windows equal.

Run 2, sample data, 30 s outages (same steps as the CI end-to-end job):
all four scenarios recovered within 31 s; the 30 s Postgres pause was
absorbed by the foreachBatch retries without a restart; reconciliation
27/27 and 3/3 windows equal, 0 repeated offsets.

No batch was committed twice to Postgres in these runs (`attempts > 1`: 0):
the crashes did not happen between a Postgres commit and the checkpoint
commit. Replay of an already committed batch is covered by the integration
test `test_commit_metrics_are_written_with_the_bars_and_count_replays`.
