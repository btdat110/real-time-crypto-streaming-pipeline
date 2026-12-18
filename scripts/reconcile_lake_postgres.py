"""Recompute closed OHLCV windows from the raw lake and compare with Postgres.

The two outputs are written by different streaming queries with different
sinks and delivery guarantees (file sink vs foreachBatch UPSERT). If both
are correct, a batch recomputation over the raw trades must give exactly the
same bars, column by column. This works for live and sample data, and is the
main assertion of the failure tests: after a crash and replay, no window may
be missing, duplicated or different.

It also checks that no Kafka (partition, offset) appears twice in the lake,
which is what the file sink's exactly-once guarantee means.

Limits, reported in the output:
- Only windows that are complete in the lake are compared (they end at least
  MARGIN before the newest trade in the lake, which is written every few minutes).
- Windows with a trade that reached Kafka more than the watermark delay after
  its trade time are skipped: the streaming job may or may not have dropped
  it, depending on the watermark at that moment.

Runs in the Spark image: make reconcile
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.config.settings import load_settings
from spark.jobs.batch_session import build_batch_session
from spark.sinks.postgres import BAR_COLUMNS, KEY_COLUMNS
from spark.transformations.aggregations import WINDOWS, ohlcv

MARGIN = timedelta(minutes=2)
VALUE_COLUMNS = [c for c in BAR_COLUMNS if c not in KEY_COLUMNS]


def as_utc(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return value


def key(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(as_utc(row[c]) for c in KEY_COLUMNS)


def same(a: Any, b: Any) -> bool:
    if isinstance(a, Decimal) or isinstance(b, Decimal):
        return Decimal(a) == Decimal(b)
    return as_utc(a) == as_utc(b)


def reader_conninfo() -> str:
    return psycopg.conninfo.make_conninfo(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["GRAFANA_DB_USER"],  # read-only role
        password=os.environ["GRAFANA_DB_PASSWORD"],
    )


def postgres_bars(window_size: str, start: datetime, end: datetime) -> dict[tuple[Any, ...], dict[str, Any]]:
    with psycopg.connect(reader_conninfo()) as conn, conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        cur.execute(
            f"SELECT {', '.join(BAR_COLUMNS)} FROM ohlcv_metrics "
            "WHERE window_size = %s AND window_start >= %s AND window_end <= %s",
            (window_size, start, end),
        )
        return {key(row): row for row in cur.fetchall()}


def postgres_first_window() -> datetime | None:
    with psycopg.connect(reader_conninfo()) as conn:
        (first,) = conn.execute("SELECT min(window_start) FROM ohlcv_metrics").fetchone()
        return first


def compare_bars(
    expected: dict[tuple[Any, ...], dict[str, Any]],
    actual: dict[tuple[Any, ...], dict[str, Any]],
    ambiguous: set[tuple[Any, ...]],
) -> tuple[int, int, int, list[str]]:
    """Returns (compared, matched, skipped, problems)."""
    compared = matched = skipped = 0
    problems: list[str] = []
    for k in sorted(set(expected) | set(actual)):
        if (k[0], k[2]) in ambiguous:
            skipped += 1
            continue
        compared += 1
        if k not in actual:
            problems.append(f"{k} missing in Postgres")
        elif k not in expected:
            problems.append(f"{k} in Postgres but not in the lake")
        else:
            diff = {
                c: (expected[k][c], actual[k][c])
                for c in VALUE_COLUMNS
                if not same(expected[k][c], actual[k][c])
            }
            if diff:
                problems.append(f"{k} differs: {diff}")
            else:
                matched += 1
    return compared, matched, skipped, problems


def compare_window_size(
    trades: DataFrame,
    late: DataFrame,
    *,
    label: str,
    duration: str,
    start: datetime,
    end: datetime,
    show: int,
) -> tuple[int, int]:
    """Compare one window size; returns (windows compared, windows that differ)."""
    size_s = int(duration.split(maxsplit=1)[0]) * 60
    # Windows that lie fully inside [start, end].
    first_window = datetime.fromtimestamp(-(-start.timestamp() // size_s) * size_s, UTC)
    last_end = datetime.fromtimestamp((end.timestamp() // size_s) * size_s, UTC)
    if last_end <= first_window:
        print(f"{label}: no complete window yet (range shorter than one window)")
        return 0, 0

    ambiguous = {
        (r["symbol"], as_utc(r["window"]["start"]))
        for r in late.groupBy("symbol", F.window("trade_time", duration).alias("window")).count().collect()
    }
    expected_rows = (
        ohlcv(trades, label)
        .where((F.col("window_start") >= first_window) & (F.col("window_end") <= last_end))
        .collect()
    )
    expected = {key(r.asDict()): r.asDict() for r in expected_rows}
    actual = postgres_bars(label, first_window, last_end)

    compared, matched, skipped, problems = compare_bars(expected, actual, ambiguous)
    print(
        f"{label}: compared {compared}, matching {matched}, different {len(problems)}, "
        f"skipped (late data) {skipped}"
    )
    for line in problems[:show]:
        print("  " + line)
    return compared, len(problems)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--watermark-seconds", type=int, default=60)
    parser.add_argument("--show", type=int, default=10, help="mismatches to print")
    args = parser.parse_args()

    settings = load_settings()
    spark = build_batch_session(settings, "reconcile-lake-postgres")
    lake = spark.read.parquet(settings.lake_raw_path)

    bounds = lake.agg(F.min("trade_time").alias("first"), F.max("trade_time").alias("last")).first()
    pg_first = postgres_first_window()
    if bounds["first"] is None or pg_first is None:
        print("Nothing to compare: the lake or ohlcv_metrics is empty")
        return 1
    # Both sides must cover the whole range: start where the later one starts.
    start = max(as_utc(bounds["first"]), as_utc(pg_first))
    end = as_utc(bounds["last"]) - MARGIN
    print(
        f"Lake trades {as_utc(bounds['first'])} .. {as_utc(bounds['last'])}; Postgres from {as_utc(pg_first)}"
    )
    print(f"Comparing windows inside [{start}, {end}]")

    failures = 0
    # The file sink claims exactly-once: every Kafka record is in the lake at
    # most once, even across crashes and replays. Duplicate trades in the lake
    # are fine (the producer or a test stream may send a trade twice, each
    # copy with its own offset); the same offset twice is not.
    repeated_offsets = lake.groupBy("kafka_partition", "kafka_offset").count().where("count > 1").count()
    print(f"Lake rows: {lake.count()}; Kafka offsets stored more than once: {repeated_offsets}")
    failures += repeated_offsets

    trades: DataFrame = lake.dropDuplicates(["symbol", "trade_id"])
    lateness = F.col("kafka_timestamp").cast("double") - F.col("trade_time").cast("double")
    late = trades.where(lateness > args.watermark_seconds)

    total_compared = 0
    for label, duration in WINDOWS.items():
        compared, different = compare_window_size(
            trades, late, label=label, duration=duration, start=start, end=end, show=args.show
        )
        total_compared += compared
        failures += different
    if total_compared == 0:
        # Comparing nothing proves nothing: treat it as a failure.
        print("No window compared")
        failures += 1

    spark.stop()
    print("RECONCILED" if failures == 0 else "NOT RECONCILED")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
