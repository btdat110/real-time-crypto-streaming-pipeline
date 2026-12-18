"""Fault-injection tests against the running Compose stack.

Each scenario breaks one component while data keeps flowing, restores it,
and waits until every streaming query has run batches again. At the end the
raw lake is reconciled with Postgres (scripts/reconcile_lake_postgres.py):
after crashes and replays, no OHLCV window may be missing, duplicated or
different, and no Kafka offset may be in the lake twice.

    spark_crash      SIGKILL the Spark JVM (Docker restarts the container)
    postgres_outage  freeze Postgres; foreachBatch fails, the job restarts and replays
    kafka_outage     stop the broker; producer buffers, Spark waits or restarts
    minio_outage     stop MinIO; the lake query fails, the job restarts

Run on the host (needs the docker CLI): make failure-test
For a quick run set LAKE_TRIGGER_INTERVAL to e.g. "30 seconds"; with the
default 5 minutes each recovery wait is longer. Use sample data with
SAMPLE_LATE_RATE=0, or live data: windows with late trades are skipped by the
reconciliation.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

QUERIES = ("dlq_invalid_trades", "raw_trades_to_lake", "ohlcv_1m", "ohlcv_5m")


def load_env(path: Path) -> dict[str, str]:
    env = {}
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if line and not line.startswith("#") and "=" in line:
            name, value = line.split("=", 1)
            env[name] = value.strip().strip('"').strip("'")
    return env


ENV = load_env(Path(".env"))


def log(message: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {message}", flush=True)


def run(*cmd: str, check: bool = True) -> str:
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def psql(sql: str) -> str:
    return run(
        "docker",
        "exec",
        "postgres",
        "psql",
        "-U",
        ENV["POSTGRES_USER"],
        "-d",
        ENV["POSTGRES_DB"],
        "-tAc",
        sql,
    )


def container(name: str) -> dict:
    return json.loads(run("docker", "inspect", name))[0]


def wait_until(description: str, predicate: Callable[[], bool], timeout_s: float) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        try:
            if predicate():
                waited = time.monotonic() - started
                log(f"  {description}: after {waited:.0f}s")
                return waited
        except RuntimeError:
            pass  # e.g. Postgres still starting
        time.sleep(3)
    raise TimeoutError(f"{description}: not within {timeout_s:.0f}s")


def queries_ran_after(moment: datetime) -> bool:
    rows = psql(
        "SELECT query_name FROM streaming_query_metrics "
        f"WHERE batch_timestamp > '{moment.isoformat()}' GROUP BY query_name"
    ).split()
    return set(QUERIES) <= set(rows)


def healthy(name: str) -> bool:
    state = container(name)["State"]
    return state["Status"] == "running" and state.get("Health", {}).get("Status") in (None, "healthy")


# --- scenarios ---------------------------------------------------------------


def spark_crash(outage_s: int) -> None:
    restarts = container("spark")["RestartCount"]
    run("docker", "exec", "spark", "pkill", "-9", "-f", "java")
    log("  killed the Spark JVM")
    wait_until(
        "Docker restarted the Spark container", lambda: container("spark")["RestartCount"] > restarts, 120
    )


def postgres_outage(outage_s: int) -> None:
    run("docker", "pause", "postgres")
    log(f"  Postgres paused for {outage_s}s")
    time.sleep(outage_s)
    run("docker", "unpause", "postgres")


def kafka_outage(outage_s: int) -> None:
    run("docker", "stop", "kafka")
    log(f"  Kafka stopped for {outage_s}s")
    time.sleep(outage_s)
    run("docker", "start", "kafka")
    wait_until("Kafka healthy", lambda: healthy("kafka"), 120)


def minio_outage(outage_s: int) -> None:
    run("docker", "stop", "minio")
    log(f"  MinIO stopped for {outage_s}s")
    time.sleep(outage_s)
    run("docker", "start", "minio")
    wait_until("MinIO healthy", lambda: healthy("minio"), 120)


SCENARIOS = {f.__name__: f for f in (spark_crash, postgres_outage, kafka_outage, minio_outage)}


def main() -> int:
    parser = argparse.ArgumentParser(description="Fault-injection tests")
    parser.add_argument("--scenarios", default=",".join(SCENARIOS))
    parser.add_argument("--outage-seconds", type=int, default=60)
    parser.add_argument("--recovery-timeout", type=int, default=600)
    parser.add_argument(
        "--settle-seconds",
        type=int,
        default=240,
        help="wait after the last scenario so the lake covers it (lake trigger + reconcile margin)",
    )
    args = parser.parse_args()

    results = []
    for name in args.scenarios.split(","):
        log(f"Scenario {name}")
        wait_until(
            "all containers healthy before the scenario",
            lambda: all(healthy(c) for c in ("kafka", "minio", "postgres", "producer", "spark")),
            300,
        )
        started = datetime.now(UTC)
        SCENARIOS[name](args.outage_seconds)
        restored = datetime.now(UTC)
        recovery_s = wait_until(
            "every query ran a batch after the fault",
            lambda r=restored: queries_ran_after(r),
            args.recovery_timeout,
        )
        restarts = container("spark")["RestartCount"]
        results.append(
            {
                "scenario": name,
                "started": started.isoformat(timespec="seconds"),
                "recovery_s": round(recovery_s),
                "spark_restart_count": restarts,
            }
        )

    log(f"Waiting {args.settle_seconds}s so the lake covers the last fault")
    time.sleep(args.settle_seconds)
    replayed = psql("SELECT count(*) FROM sink_commit_metrics WHERE attempts > 1")
    log("Reconciling lake and Postgres")
    reconcile = subprocess.run(
        ["make", "--no-print-directory", "reconcile"], capture_output=True, text=True, check=False
    )
    report = [
        line for line in reconcile.stdout.splitlines() if not line.startswith(("WARN", "docker run", "\t"))
    ]
    print("\n".join(report))

    print("\nScenario results (measured)")
    for result in results:
        print(
            f"  {result['scenario']:16} started {result['started']}  recovered after {result['recovery_s']}s"
            f"  (Spark container restart count so far: {result['spark_restart_count']})"
        )
    print(f"  Postgres batches committed more than once (replays): {replayed}")
    ok = reconcile.returncode == 0
    print("FAILURE TESTS PASSED" if ok else "FAILURE TESTS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
