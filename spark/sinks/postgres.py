"""OHLCV bars -> PostgreSQL with an idempotent UPSERT, via foreachBatch.

Delivery: foreachBatch is at-least-once. If the job dies after writing a batch
but before Spark commits it to the checkpoint, the same batch (same offsets,
same state, same batch id) runs again on restart and writes the same rows.
The UPSERT turns that replay into a no-op change, so the table ends up as if
every batch had been written once.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import psycopg

if TYPE_CHECKING:
    # Type-only imports keep this module importable without PySpark, so the
    # UPSERT logic can be tested against Postgres from a plain Python image.
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming import StreamingQuery

    from spark.config.settings import SparkJobSettings

logger = logging.getLogger("spark.sink.postgres")

BAR_COLUMNS = [
    "symbol",
    "window_size",
    "window_start",
    "window_end",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "avg_price",
    "vwap",
    "volume",
    "quote_volume",
    "trade_count",
    "first_trade_id",
    "last_trade_id",
    "last_trade_time",
]
KEY_COLUMNS = ("symbol", "window_size", "window_start")

# Update mode sends the full current value of a window, not a delta, so the
# existing row is replaced, never added to. The table name is unqualified so it
# follows the connection's search_path (the integration tests use a scratch schema).
UPSERT_SQL = f"""
INSERT INTO ohlcv_metrics ({", ".join(BAR_COLUMNS)}, spark_batch_id, updated_at)
VALUES ({", ".join(f"%({c})s" for c in BAR_COLUMNS)}, %(spark_batch_id)s, now())
ON CONFLICT ({", ".join(KEY_COLUMNS)}) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in BAR_COLUMNS if c not in KEY_COLUMNS)},
    spark_batch_id = EXCLUDED.spark_batch_id,
    updated_at = now()
"""

# Written in the same transaction as the bars, right after them, so
# clock_timestamp() is within milliseconds of the commit. A replayed batch
# updates the row and counts the extra commit.
COMMIT_METRICS_SQL = """
INSERT INTO sink_commit_metrics AS m
    (query_name, batch_id, rows_written, newest_trade_time, oldest_trade_time, committed_at)
VALUES
    (%(query_name)s, %(batch_id)s, %(rows_written)s, %(newest_trade_time)s, %(oldest_trade_time)s,
     clock_timestamp())
ON CONFLICT (query_name, batch_id) DO UPDATE SET
    rows_written = EXCLUDED.rows_written,
    newest_trade_time = EXCLUDED.newest_trade_time,
    oldest_trade_time = EXCLUDED.oldest_trade_time,
    committed_at = EXCLUDED.committed_at,
    attempts = m.attempts + 1
"""

MAX_ATTEMPTS = 3


def _as_utc(value: Any) -> Any:
    # collect() returns naive datetimes; they are UTC because the container's
    # TZ is UTC. Attaching the zone explicitly makes the timestamptz values
    # correct no matter what TimeZone the Postgres session uses.
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def to_parameters(rows: Iterable[Mapping[str, Any]], batch_id: int) -> list[dict[str, Any]]:
    return [{**{c: _as_utc(row[c]) for c in BAR_COLUMNS}, "spark_batch_id": batch_id} for row in rows]


def commit_metrics(query_name: str, batch_id: int, rows: list[dict[str, Any]]) -> dict[str, Any]:
    trade_times = [row["last_trade_time"] for row in rows]
    return {
        "query_name": query_name,
        "batch_id": batch_id,
        "rows_written": len(rows),
        "newest_trade_time": max(trade_times),
        "oldest_trade_time": min(trade_times),
    }


def upsert_bars(
    conn: psycopg.Connection, rows: list[dict[str, Any]], metrics: dict[str, Any] | None = None
) -> None:
    """Write all rows, and the batch's commit metrics, in one transaction:
    either the whole micro-batch is visible or none of it is."""
    with conn.transaction(), conn.cursor() as cursor:
        cursor.executemany(UPSERT_SQL, rows)
        if metrics is not None:
            cursor.execute(COMMIT_METRICS_SQL, metrics)


class PostgresBarWriter:
    """foreachBatch callback. Runs on the driver for every micro-batch."""

    def __init__(self, conninfo: str, query_name: str, sleep: Callable[[float], None] = time.sleep) -> None:
        self._conninfo = conninfo
        self._query_name = query_name
        self._sleep = sleep

    def __call__(self, batch: DataFrame, batch_id: int) -> None:
        # Bars are few (symbols x changed windows), so collecting them to the
        # driver is cheap. A large output would be written from the executors
        # with foreachPartition instead.
        rows = to_parameters((r.asDict() for r in batch.collect()), batch_id)
        if not rows:
            return
        metrics = commit_metrics(self._query_name, batch_id, rows)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                with psycopg.connect(self._conninfo, connect_timeout=10) as conn:
                    upsert_bars(conn, rows, metrics)
                logger.debug("Upserted bars", extra={"batch_id": batch_id, "rows": len(rows)})
                return
            except psycopg.OperationalError as exc:
                # Connection-level problems (Postgres restarting) are retried a
                # few times; after that the batch fails, the query stops, and
                # the restarted job replays the batch from the checkpoint.
                if attempt == MAX_ATTEMPTS:
                    raise
                logger.warning(
                    "Postgres write failed, retrying",
                    extra={"batch_id": batch_id, "attempt": attempt, "error": str(exc)},
                )
                self._sleep(2**attempt)


def start_postgres_query(bars: DataFrame, query_name: str, settings: SparkJobSettings) -> StreamingQuery:
    return (
        bars.writeStream.queryName(query_name)
        .outputMode("update")
        .foreachBatch(PostgresBarWriter(settings.postgres_conninfo, query_name))
        .option("checkpointLocation", settings.checkpoint(query_name))
        .trigger(processingTime=settings.aggregate_trigger)
        .start()
    )
