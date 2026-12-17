"""Streaming query progress -> PostgreSQL, for the Grafana health panels.

The StreamingQueryListener callbacks run on Spark's listener thread. A slow or
unreachable Postgres must not hold that thread up, and must never stop the
pipeline, so the listener only puts rows on a bounded queue and a background
thread writes them. When the queue is full, rows are dropped and counted:
these are monitoring rows, and losing a few is better than unbounded memory.
"""

from __future__ import annotations

import logging
import queue
import threading
from collections.abc import Callable, Mapping
from typing import Any

import psycopg

logger = logging.getLogger("spark.sink.query_metrics")

METRIC_COLUMNS = [
    "query_id",
    "run_id",
    "query_name",
    "batch_id",
    "batch_timestamp",
    "num_input_rows",
    "input_rows_per_second",
    "processed_rows_per_second",
    "batch_duration_ms",
    "kafka_lag_messages",
    "num_output_rows",
    "state_rows",
    "rows_dropped_by_watermark",
    "watermark",
]

# A batch that is re-run after a failure reports progress again under the same
# (query_id, batch_id); the newer report replaces the older one.
INSERT_SQL = f"""
INSERT INTO streaming_query_metrics ({", ".join(METRIC_COLUMNS)}, recorded_at)
VALUES ({", ".join(f"%({c})s" for c in METRIC_COLUMNS)}, now())
ON CONFLICT (query_id, batch_id) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in METRIC_COLUMNS if c not in ("query_id", "batch_id"))},
    recorded_at = now()
"""

# Spark reports this watermark before a query has seen any event-time data.
EPOCH_WATERMARK = "1970-01-01T00:00:00.000Z"


def metrics_row(summary: Mapping[str, Any]) -> dict[str, Any]:
    """Turn a summarize_progress() dict into the parameters of INSERT_SQL."""
    output_rows = summary.get("num_output_rows")
    watermark = summary.get("watermark")
    return {
        "query_id": summary["query_id"],
        "run_id": summary["run_id"],
        "query_name": summary["query_name"],
        "batch_id": summary["batch_id"],
        "batch_timestamp": summary["batch_timestamp"],
        "num_input_rows": summary.get("num_input_rows") or 0,
        "input_rows_per_second": summary.get("input_rows_per_second"),
        "processed_rows_per_second": summary.get("processed_rows_per_second"),
        "batch_duration_ms": summary.get("batch_duration_ms"),
        "kafka_lag_messages": summary.get("max_offsets_behind_latest"),
        # foreachBatch and some other sinks report -1: unknown, not zero.
        "num_output_rows": output_rows if output_rows is not None and output_rows >= 0 else None,
        "state_rows": summary.get("state_rows"),
        "rows_dropped_by_watermark": summary.get("rows_dropped_by_watermark"),
        "watermark": None if watermark in (None, EPOCH_WATERMARK) else watermark,
    }


class QueryMetricsWriter:
    """Writes metric rows to Postgres from a daemon thread."""

    def __init__(
        self,
        conninfo: str,
        *,
        max_queue: int = 10_000,
        retry_interval_s: float = 5.0,
        connect: Callable[..., Any] = psycopg.connect,
    ) -> None:
        self._conninfo = conninfo
        self._queue: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=max_queue)
        self._retry_interval_s = retry_interval_s
        self._connect = connect
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="query-metrics-writer", daemon=True)
        self.written = 0
        self.dropped = 0

    def start(self) -> None:
        self._thread.start()

    def submit(self, row: dict[str, Any]) -> bool:
        """Never blocks. Returns False if the row was dropped."""
        try:
            self._queue.put_nowait(row)
            return True
        except queue.Full:
            self.dropped += 1
            if self.dropped == 1 or self.dropped % 1000 == 0:
                logger.warning("Metrics queue full, dropping rows", extra={"dropped": self.dropped})
            return False

    def close(self, timeout_s: float = 10.0) -> None:
        """Write what is queued, unless Postgres is unreachable, then stop."""
        self._stop.set()
        self._thread.join(timeout_s)
        logger.info("Metrics writer stopped", extra={"written": self.written, "dropped": self.dropped})

    def _run(self) -> None:
        conn = None
        try:
            while True:
                try:
                    row = self._queue.get(timeout=0.5)
                except queue.Empty:
                    if self._stop.is_set():
                        return
                    continue
                conn = self._write(conn, row)
        finally:
            if conn is not None:
                conn.close()

    def _discard_queued(self) -> int:
        discarded = 0
        while True:
            try:
                self._queue.get_nowait()
            except queue.Empty:
                return discarded
            discarded += 1

    def _write(self, conn: Any, row: dict[str, Any]) -> Any:
        failures = 0
        while True:
            try:
                if conn is None or conn.closed:
                    conn = self._connect(self._conninfo, connect_timeout=5, autocommit=True)
                conn.execute(INSERT_SQL, row)
                self.written += 1
                if failures:
                    logger.info("Metrics writer reconnected", extra={"failed_attempts": failures})
                return conn
            except psycopg.OperationalError as exc:
                # Postgres down or restarting: keep the row and retry. Rows
                # that arrive meanwhile wait in the queue (or are dropped if
                # it fills up). On shutdown, give up instead of waiting.
                if conn is not None:
                    conn.close()
                conn = None
                failures += 1
                if failures == 1:
                    logger.warning("Metrics write failed, retrying", extra={"error": str(exc)})
                if self._stop.wait(self._retry_interval_s):
                    self.dropped += 1 + self._discard_queued()
                    return None
            except psycopg.Error as exc:
                # A bad row (e.g. a constraint violation) would fail forever.
                self.dropped += 1
                logger.error("Metrics row rejected", extra={"error": str(exc), "row": row})
                return conn
