"""Logs each micro-batch's progress as one JSON line, hands it to the metrics
writer (Postgres, for Grafana) and refreshes the health-check heartbeat."""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql.streaming import StreamingQueryListener

from spark.sinks.query_metrics import QueryMetricsWriter, metrics_row

logger = logging.getLogger("spark.progress")


def summarize_progress(progress: dict[str, Any]) -> dict[str, Any]:
    """Pick the numbers worth watching out of a StreamingQueryProgress JSON."""
    sources = progress.get("sources") or []
    source_metrics = sources[0].get("metrics", {}) if sources else {}
    state = progress.get("stateOperators") or []
    # Kafka lag as Spark sees it. Spark tracks offsets in its checkpoint, not in
    # a Kafka consumer group, so this is the only place the lag is visible.
    lag = source_metrics.get("maxOffsetsBehindLatest")
    return {
        "query_name": progress.get("name"),
        "query_id": progress.get("id"),
        "run_id": progress.get("runId"),
        "batch_id": progress.get("batchId"),
        "batch_timestamp": progress.get("timestamp"),
        "num_input_rows": progress.get("numInputRows"),
        "input_rows_per_second": progress.get("inputRowsPerSecond"),
        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
        "batch_duration_ms": (progress.get("durationMs") or {}).get("triggerExecution"),
        "watermark": (progress.get("eventTime") or {}).get("watermark"),
        "max_offsets_behind_latest": int(lag) if lag is not None else None,
        "num_output_rows": (progress.get("sink") or {}).get("numOutputRows"),
        "state_rows": sum(op.get("numRowsTotal", 0) for op in state),
        "rows_dropped_by_watermark": sum(op.get("numRowsDroppedByWatermark", 0) for op in state),
    }


def summarize_error(text: str | None) -> str | None:
    """One line that names the cause of a query failure.

    A failure in Python code (foreachBatch) arrives as a py4j message: a Python
    traceback followed by the JVM stack ("\tat ..."). The cause is the last line
    of the Python part, e.g. "psycopg.errors.ConnectionTimeout: ...".
    """
    if not text:
        return None
    # StreamingQueryException appends the query description and logical plan.
    text = text.split("=== Streaming Query ===", 1)[0]
    python_part = text.split("\n\tat ", 1)[0]
    lines = [line.strip() for line in python_part.splitlines() if line.strip()]
    return lines[-1] if lines else text.strip()


class ProgressListener(StreamingQueryListener):
    def __init__(self, heartbeat_file: str, metrics_writer: QueryMetricsWriter | None = None) -> None:
        self._heartbeat = Path(heartbeat_file)
        self._metrics_writer = metrics_writer

    def onQueryStarted(self, event: Any) -> None:  # noqa: N802 (Spark's method name)
        logger.info("Query started", extra={"query_name": event.name, "query_id": str(event.id)})

    def onQueryProgress(self, event: Any) -> None:  # noqa: N802
        summary = summarize_progress(json.loads(event.progress.json))
        logger.info("Query progress", extra=summary)
        if self._metrics_writer is not None:
            self._metrics_writer.submit(metrics_row(summary))
        self._heartbeat.touch()

    def onQueryIdle(self, event: Any) -> None:  # noqa: N802
        # A query with no new data is still alive.
        self._heartbeat.touch()

    def onQueryTerminated(self, event: Any) -> None:  # noqa: N802
        level = logging.ERROR if event.exception else logging.INFO
        # The full JVM + Python trace is already in the Spark log.
        logger.log(
            level,
            "Query terminated",
            extra={"query_id": str(event.id), "error": summarize_error(event.exception)},
        )
