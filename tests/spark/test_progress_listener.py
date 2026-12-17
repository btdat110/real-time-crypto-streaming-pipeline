from spark.jobs.progress_listener import summarize_error, summarize_progress

PY4J_ERROR = (
    "An exception was raised by the Python Proxy. Return Message: Traceback (most recent call last):\n"
    '  File "/app/spark/sinks/postgres.py", line 101, in __call__\n'
    "    with psycopg.connect(self._conninfo, connect_timeout=10) as conn:\n"
    "psycopg.errors.ConnectionTimeout: connection timeout expired\n"
    "\n"
    "\tat py4j.Protocol.getReturnValue(Protocol.java:476)\n"
    "\tat py4j.reflection.PythonProxyHandler.invoke(PythonProxyHandler.java:108)\n"
)


def test_summarize_error_names_the_python_exception():
    assert summarize_error(PY4J_ERROR) == "psycopg.errors.ConnectionTimeout: connection timeout expired"


def test_summarize_error_ignores_the_appended_query_plan():
    message = (
        "[STREAM_FAILED] Query [id = 1] terminated with exception: " + PY4J_ERROR + "\n"
        "=== Streaming Query ===\nIdentifier: ohlcv_1m\nCurrent Logical Plan:\n"
        "+- StreamingDataSourceV2Relation [key#7, value#8]\n"
    )

    assert summarize_error(message) == "psycopg.errors.ConnectionTimeout: connection timeout expired"


def test_summarize_error_handles_plain_and_empty_messages():
    assert summarize_error("Kafka is down") == "Kafka is down"
    assert summarize_error(None) is None


def test_summarize_progress_extracts_lag_watermark_and_drops():
    progress = {
        "id": "q",
        "runId": "r",
        "name": "ohlcv_1m",
        "batchId": 7,
        "timestamp": "2026-12-17T10:00:00.000Z",
        "numInputRows": 500,
        "inputRowsPerSecond": 50.0,
        "processedRowsPerSecond": 600.0,
        "durationMs": {"triggerExecution": 830},
        "eventTime": {"watermark": "2026-12-17T09:59:00.000Z"},
        "stateOperators": [
            {"numRowsTotal": 100, "numRowsDroppedByWatermark": 2},
            {"numRowsTotal": 6, "numRowsDroppedByWatermark": 1},
        ],
        "sources": [{"metrics": {"maxOffsetsBehindLatest": "12"}}],
        "sink": {"description": "ForeachBatchSink", "numOutputRows": -1},
    }

    summary = summarize_progress(progress)

    assert summary["max_offsets_behind_latest"] == 12
    assert summary["num_output_rows"] == -1
    assert summary["state_rows"] == 106
    assert summary["rows_dropped_by_watermark"] == 3
    assert summary["batch_duration_ms"] == 830
    assert summary["watermark"] == "2026-12-17T09:59:00.000Z"
