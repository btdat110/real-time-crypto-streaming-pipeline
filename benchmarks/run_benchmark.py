"""Throughput and latency benchmark on the local Compose stack.

Two experiments, both with the sample producer (live Binance traffic is only
~50 trades/s and cannot be turned up):

1. Sustained load: run the producer at each target rate for a while and
   measure what the pipeline keeps up with: rate actually produced (Kafka
   offsets), rows/s Spark processed, batch duration against the 10 s trigger,
   Kafka lag and trade -> Postgres latency.
2. Catch-up: stop Spark, let a backlog build up in Kafka, start Spark and
   measure how fast it works through the backlog.

Every number comes from Kafka offsets or the metric tables the pipeline
writes; nothing is estimated. Results go to benchmarks/results/ as JSON and
Markdown. The numbers describe this machine and this configuration only.

The script changes the producer's rate, so the stack must already run in
sample mode (PRODUCER_SOURCE=sample). Do not run it against data you keep:
benchmark trades end up in the lake and in Postgres.

Usage: python3 benchmarks/run_benchmark.py --rates 500,2000,5000 --duration 180
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from failure_tests import ENV, container, log, psql, run, wait_until  # noqa: E402

RESULTS = Path(__file__).resolve().parent / "results"
TOPIC = ENV.get("KAFKA_TRADES_TOPIC", "crypto.trades.raw")


def kafka_end_offset_total() -> int:
    out = run(
        "docker",
        "exec",
        "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "localhost:9092",
        "--topic",
        TOPIC,
    )
    return sum(int(line.rsplit(":", 1)[1]) for line in out.splitlines() if line.count(":") == 2)


def set_producer_rate(rate: int) -> None:
    env = {**os.environ, "PRODUCER_SOURCE": "sample", "SAMPLE_EVENTS_PER_SECOND": str(rate)}
    subprocess.run(
        ["docker", "compose", "up", "-d", "--no-deps", "producer"], env=env, check=True, capture_output=True
    )
    rate_in_container = next(
        e.split("=", 1)[1]
        for e in container("producer")["Config"]["Env"]
        if e.startswith("SAMPLE_EVENTS_PER_SECOND=")
    )
    if rate_in_container != str(rate):
        raise RuntimeError(f"producer runs at {rate_in_container}/s, expected {rate}/s")


def one(sql: str) -> list[str]:
    return psql(sql).split("|")


def batch_stats(query: str, since: datetime, until: datetime) -> dict:
    where = (
        f"query_name = '{query}' AND batch_timestamp >= '{since.isoformat()}' "
        f"AND batch_timestamp < '{until.isoformat()}'"
    )
    row = one(
        "SELECT count(*), coalesce(sum(num_input_rows), 0), "
        "round(percentile_cont(0.5) WITHIN GROUP (ORDER BY batch_duration_ms)::numeric), "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY batch_duration_ms)::numeric), "
        "max(batch_duration_ms), coalesce(max(kafka_lag_messages), 0), "
        "round(avg(processed_rows_per_second)::numeric) "
        f"FROM streaming_query_metrics WHERE {where}"
    )
    keys = (
        "batches",
        "rows",
        "duration_p50_ms",
        "duration_p95_ms",
        "duration_max_ms",
        "max_lag",
        "processed_rows_per_s_avg",
    )
    return {k: (float(v) if v else None) for k, v in zip(keys, row, strict=True)}


def latency_stats(query: str, since: datetime, until: datetime) -> dict:
    row = one(
        "SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY l)::numeric, 2), "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY l)::numeric, 2), round(max(l)::numeric, 2) FROM ("
        "SELECT extract(epoch FROM committed_at - newest_trade_time) AS l FROM sink_commit_metrics "
        f"WHERE query_name = '{query}' AND committed_at >= '{since.isoformat()}' "
        f"AND committed_at < '{until.isoformat()}') t"
    )
    return {k: (float(v) if v else None) for k, v in zip(("p50_s", "p95_s", "max_s"), row, strict=True)}


def sustained(rate: int, duration_s: int, warmup_s: int) -> dict:
    log(f"Sustained load at {rate} trades/s for {duration_s}s (+{warmup_s}s warm-up)")
    set_producer_rate(rate)
    time.sleep(warmup_s)
    start, offsets_start = datetime.now(UTC), kafka_end_offset_total()
    time.sleep(duration_s)
    end, offsets_end = datetime.now(UTC), kafka_end_offset_total()
    elapsed = (end - start).total_seconds()
    result = {
        "target_rate": rate,
        "measured_seconds": round(elapsed),
        "produced_per_s": round((offsets_end - offsets_start) / elapsed),
        "ohlcv_1m": batch_stats("ohlcv_1m", start, end),
        "raw_trades_to_lake": batch_stats("raw_trades_to_lake", start, end),
        "latency_ohlcv_1m": latency_stats("ohlcv_1m", start, end),
    }
    bars = result["ohlcv_1m"]
    result["spark_rows_per_s"] = round(bars["rows"] / elapsed) if bars["rows"] else 0
    log(
        f"  produced {result['produced_per_s']}/s, Spark ohlcv_1m read {result['spark_rows_per_s']}/s, "
        f"batch p95 {bars['duration_p95_ms']} ms, max lag {bars['max_lag']}, "
        f"latency p95 {result['latency_ohlcv_1m']['p95_s']} s"
    )
    return result


def catch_up(rate: int, backlog_s: int, timeout_s: int) -> dict:
    log(f"Catch-up: Spark stopped for {backlog_s}s while the producer runs at {rate}/s")
    set_producer_rate(rate)
    time.sleep(20)
    run("docker", "stop", "spark")
    stopped_offsets = kafka_end_offset_total()
    time.sleep(backlog_s)
    backlog_offsets = kafka_end_offset_total()
    started = datetime.now(UTC)
    run("docker", "start", "spark")

    def drained() -> bool:
        row = one(
            "SELECT count(*), coalesce(sum(num_input_rows), 0), max(batch_timestamp) "
            "FROM streaming_query_metrics "
            f"WHERE query_name = 'ohlcv_1m' AND batch_timestamp > '{started.isoformat()}' "
            "AND kafka_lag_messages = 0 AND num_input_rows < "
            f"{max(rate * 20, 1000)}"
        )
        return int(row[0]) > 0

    drain_s = wait_until("ohlcv_1m caught up (lag 0, normal batch size)", drained, timeout_s)
    done = datetime.now(UTC)
    stats = batch_stats("ohlcv_1m", started, done)
    result = {
        "producer_rate": rate,
        "spark_down_seconds": backlog_s,
        "backlog_messages_when_restarted": backlog_offsets - stopped_offsets,
        "seconds_from_start_to_caught_up": round(drain_s),
        "ohlcv_1m_during_catch_up": stats,
        "catch_up_rows_per_s": round(stats["rows"] / drain_s) if stats["rows"] else 0,
        "lake_during_catch_up": batch_stats("raw_trades_to_lake", started, done),
    }
    log(
        f"  backlog {result['backlog_messages_when_restarted']} msgs, "
        f"caught up after {result['seconds_from_start_to_caught_up']}s "
        f"(incl. JVM start), {result['catch_up_rows_per_s']} rows/s"
    )
    return result


def environment() -> dict:
    info = json.loads(run("docker", "info", "--format", "{{json .}}"))
    spark_env = dict(e.split("=", 1) for e in container("spark")["Config"]["Env"])
    return {
        "date_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "host": f"{platform.system()} {platform.machine()}",
        "docker_cpus": info.get("NCPU"),
        "docker_memory_gib": round(info.get("MemTotal", 0) / 2**30, 1),
        "spark": "local[*] in one container, mem_limit 3g, driver 2g, 6 shuffle partitions",
        "kafka": f"{TOPIC}, 6 partitions, single broker",
        # What the running Spark container actually uses (shell overrides win over .env).
        **{
            name.lower(): spark_env.get(name)
            for name in (
                "AGGREGATE_TRIGGER_INTERVAL",
                "LAKE_TRIGGER_INTERVAL",
                "KAFKA_MAX_OFFSETS_PER_TRIGGER",
                "LAKE_MAX_OFFSETS_PER_TRIGGER",
            )
        },
    }


def markdown(report: dict) -> str:
    lines = ["# Benchmark results", "", "Environment:", ""]
    lines += [f"- {k}: {v}" for k, v in report["environment"].items()]
    lines += [
        "",
        "## Sustained load",
        "",
        "| Target/s | Produced/s | Spark read/s | Batch p50 / p95 / max (ms) | Max lag "
        "| Latency p50 / p95 / max (s) |",
        "|---|---|---|---|---|---|",
    ]
    for r in report["sustained"]:
        b, lat = r["ohlcv_1m"], r["latency_ohlcv_1m"]
        lines.append(
            f"| {r['target_rate']} | {r['produced_per_s']} | {r['spark_rows_per_s']} | "
            f"{b['duration_p50_ms']:.0f} / {b['duration_p95_ms']:.0f} / {b['duration_max_ms']:.0f} | "
            f"{b['max_lag']:.0f} | {lat['p50_s']} / {lat['p95_s']} / {lat['max_s']} |"
        )
    if report.get("catch_up"):
        c = report["catch_up"]
        lines += [
            "",
            "## Catch-up after downtime",
            "",
            f"- Spark down for {c['spark_down_seconds']} s while producing {c['producer_rate']}/s",
            f"- Backlog at restart: {c['backlog_messages_when_restarted']} messages",
            f"- Caught up {c['seconds_from_start_to_caught_up']} s after `docker start` "
            "(includes JVM and query start)",
            f"- ohlcv_1m read {c['catch_up_rows_per_s']} rows/s on average over that time, "
            f"largest batch {c['ohlcv_1m_during_catch_up']['duration_max_ms']:.0f} ms",
        ]
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Pipeline benchmark")
    parser.add_argument("--rates", default="500,2000,5000")
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--warmup", type=int, default=40)
    parser.add_argument("--catch-up-rate", type=int, default=2000)
    parser.add_argument("--catch-up-seconds", type=int, default=300)
    parser.add_argument("--skip-catch-up", action="store_true")
    args = parser.parse_args()

    if ENV.get("PRODUCER_SOURCE", "binance") != "sample" and os.environ.get("PRODUCER_SOURCE") != "sample":
        print("Run the stack in sample mode: PRODUCER_SOURCE=sample make up")
        return 2

    report = {"environment": environment(), "sustained": []}
    for rate in (int(r) for r in args.rates.split(",")):
        report["sustained"].append(sustained(rate, args.duration, args.warmup))
    if not args.skip_catch_up:
        report["catch_up"] = catch_up(args.catch_up_rate, args.catch_up_seconds, timeout_s=900)

    RESULTS.mkdir(exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    (RESULTS / f"benchmark-{stamp}.json").write_text(json.dumps(report, indent=2))
    (RESULTS / f"benchmark-{stamp}.md").write_text(markdown(report))
    print(markdown(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
