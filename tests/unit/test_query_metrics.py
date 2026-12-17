"""QueryMetricsWriter and metrics_row without a database."""

import threading
import time

import psycopg

from spark.sinks.query_metrics import INSERT_SQL, METRIC_COLUMNS, QueryMetricsWriter, metrics_row


def summary(**overrides):
    data = {
        "query_name": "ohlcv_1m",
        "query_id": "6b8e0411-ee17-43c3-8bb6-e508dbd87bd4",
        "run_id": "24acd1d4-fd0d-49f1-914a-99a154e28e18",
        "batch_id": 7,
        "batch_timestamp": "2026-12-17T10:00:00.000Z",
        "num_input_rows": 500,
        "input_rows_per_second": 50.0,
        "processed_rows_per_second": 600.0,
        "batch_duration_ms": 830,
        "watermark": "2026-12-17T09:59:00.000Z",
        "max_offsets_behind_latest": 12,
        "num_output_rows": -1,
        "state_rows": 106,
        "rows_dropped_by_watermark": 3,
    }
    data.update(overrides)
    return data


class FakeConnection:
    def __init__(self, log, fail_with=None):
        self.log = log
        self.fail_with = fail_with
        self.closed = False

    def execute(self, sql, params):
        if self.fail_with:
            raise self.fail_with
        self.log.append(params["batch_id"])

    def close(self):
        self.closed = True


def wait_until(predicate, timeout_s=5.0):
    deadline = time.monotonic() + timeout_s
    while not predicate():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.01)


def test_metrics_row_matches_the_insert_columns():
    row = metrics_row(summary())

    assert set(row) == set(METRIC_COLUMNS)
    assert row["kafka_lag_messages"] == 12
    assert "ON CONFLICT (query_id, batch_id) DO UPDATE" in INSERT_SQL


def test_unknown_output_rows_and_initial_watermark_become_null():
    row = metrics_row(summary(num_output_rows=-1, watermark="1970-01-01T00:00:00.000Z"))

    assert row["num_output_rows"] is None
    assert row["watermark"] is None
    assert metrics_row(summary(num_output_rows=42))["num_output_rows"] == 42


def test_writes_rows_in_order_on_one_connection():
    written, connections = [], []

    def connect(conninfo, **kwargs):
        connections.append(FakeConnection(written))
        return connections[-1]

    writer = QueryMetricsWriter("host=x", connect=connect)
    writer.start()
    for batch_id in range(5):
        assert writer.submit(metrics_row(summary(batch_id=batch_id)))
    writer.close()

    assert written == [0, 1, 2, 3, 4]
    assert len(connections) == 1
    assert connections[0].closed


def test_reconnects_and_keeps_the_row_when_postgres_is_down():
    written, attempts = [], []

    def connect(conninfo, **kwargs):
        attempts.append(1)
        if len(attempts) <= 2:
            raise psycopg.OperationalError("connection refused")
        return FakeConnection(written)

    writer = QueryMetricsWriter("host=x", retry_interval_s=0.01, connect=connect)
    writer.start()
    writer.submit(metrics_row(summary(batch_id=1)))
    wait_until(lambda: written == [1])
    writer.close()

    assert len(attempts) == 3
    assert writer.dropped == 0


def test_submit_never_blocks_and_counts_drops_when_full():
    release = threading.Event()

    def connect(conninfo, **kwargs):
        release.wait(5)  # the writer thread is stuck connecting
        return FakeConnection([])

    writer = QueryMetricsWriter("host=x", max_queue=2, connect=connect)
    writer.start()
    results = [writer.submit(metrics_row(summary(batch_id=i))) for i in range(10)]
    release.set()
    writer.close()

    # One row may already be taken by the thread, so 2 or 3 fit.
    assert results.count(True) in (2, 3)
    assert writer.dropped == results.count(False)


def test_gives_up_on_shutdown_when_postgres_stays_down():
    def connect(conninfo, **kwargs):
        raise psycopg.OperationalError("connection refused")

    writer = QueryMetricsWriter("host=x", retry_interval_s=60, connect=connect)
    writer.start()
    for batch_id in range(3):
        writer.submit(metrics_row(summary(batch_id=batch_id)))

    started = time.monotonic()
    writer.close(timeout_s=5)

    assert time.monotonic() - started < 2
    assert writer.dropped == 3
    assert writer.written == 0


def test_a_rejected_row_is_dropped_and_writing_continues():
    written = []
    bad = FakeConnection(written, fail_with=psycopg.errors.NotNullViolation("null query_id"))
    good = FakeConnection(written)
    connections = iter([bad, good])

    writer = QueryMetricsWriter("host=x", connect=lambda conninfo, **kw: next(connections))
    writer.start()
    writer.submit(metrics_row(summary(batch_id=1)))
    wait_until(lambda: writer.dropped == 1)
    bad.fail_with = None
    writer.submit(metrics_row(summary(batch_id=2)))
    writer.close()

    assert written == [2]
