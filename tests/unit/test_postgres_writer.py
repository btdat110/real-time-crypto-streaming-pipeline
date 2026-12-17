"""PostgresBarWriter without a database: parameter building and retries."""

from datetime import UTC, datetime
from decimal import Decimal

import psycopg
import pytest

from spark.sinks import postgres
from spark.sinks.postgres import BAR_COLUMNS, PostgresBarWriter, to_parameters


def bar(**overrides):
    row = {
        "symbol": "BTCUSDT",
        "window_size": "1m",
        "window_start": datetime(2026, 1, 1, 10, 0),
        "window_end": datetime(2026, 1, 1, 10, 1),
        "open_price": Decimal("100"),
        "high_price": Decimal("110"),
        "low_price": Decimal("90"),
        "close_price": Decimal("105"),
        "avg_price": Decimal("101"),
        "vwap": Decimal("102"),
        "volume": Decimal("3"),
        "quote_volume": Decimal("306"),
        "trade_count": 3,
        "first_trade_id": 1,
        "last_trade_id": 3,
        "last_trade_time": datetime(2026, 1, 1, 10, 0, 59),
    }
    row.update(overrides)
    return row


class FakeRow:
    def __init__(self, data):
        self._data = data

    def asDict(self):  # noqa: N802 (PySpark's Row API)
        return self._data


class FakeBatch:
    def __init__(self, rows):
        self._rows = [FakeRow(r) for r in rows]

    def collect(self):
        return self._rows


def test_parameters_carry_batch_id_and_utc_timestamps():
    (params,) = to_parameters([bar()], batch_id=7)

    assert params["spark_batch_id"] == 7
    assert params["window_start"] == datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    assert params["last_trade_time"].tzinfo is UTC
    assert set(params) == {*BAR_COLUMNS, "spark_batch_id"}


def test_upsert_replaces_values_instead_of_adding():
    sql = postgres.UPSERT_SQL

    assert "ON CONFLICT (symbol, window_size, window_start) DO UPDATE" in sql
    assert "trade_count = EXCLUDED.trade_count" in sql
    assert "ohlcv_metrics.trade_count +" not in sql


def test_empty_batch_does_not_connect(monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("must not connect")

    monkeypatch.setattr(psycopg, "connect", fail)

    PostgresBarWriter("host=x", "ohlcv_1m")(FakeBatch([]), 1)


def test_retries_connection_errors_then_succeeds(monkeypatch):
    attempts, written, sleeps = [], [], []

    class FakeConnection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def connect(conninfo, connect_timeout):
        attempts.append(conninfo)
        if len(attempts) < 3:
            raise psycopg.OperationalError("connection refused")
        return FakeConnection()

    monkeypatch.setattr(psycopg, "connect", connect)
    monkeypatch.setattr(postgres, "upsert_bars", lambda conn, rows, metrics: written.append((rows, metrics)))

    PostgresBarWriter("host=x", "ohlcv_1m", sleep=sleeps.append)(FakeBatch([bar()]), 5)

    assert len(attempts) == 3
    assert sleeps == [2, 4]
    ((rows, metrics),) = written
    assert [r["spark_batch_id"] for r in rows] == [5]
    assert (metrics["query_name"], metrics["batch_id"]) == ("ohlcv_1m", 5)


def test_gives_up_after_max_attempts(monkeypatch):
    def connect(conninfo, connect_timeout):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(psycopg, "connect", connect)

    with pytest.raises(psycopg.OperationalError):
        PostgresBarWriter("host=x", "ohlcv_1m", sleep=lambda s: None)(FakeBatch([bar()]), 5)


def test_commit_metrics_span_the_trade_times_of_the_batch():
    rows = to_parameters(
        [
            bar(last_trade_time=datetime(2026, 1, 1, 10, 0, 59)),
            bar(symbol="ETHUSDT", last_trade_time=datetime(2026, 1, 1, 10, 0, 41)),
        ],
        batch_id=9,
    )

    metrics = postgres.commit_metrics("ohlcv_5m", 9, rows)

    assert metrics["rows_written"] == 2
    assert metrics["newest_trade_time"] == datetime(2026, 1, 1, 10, 0, 59, tzinfo=UTC)
    assert metrics["oldest_trade_time"] == datetime(2026, 1, 1, 10, 0, 41, tzinfo=UTC)


def test_a_replayed_batch_counts_as_another_attempt():
    sql = postgres.COMMIT_METRICS_SQL

    assert "ON CONFLICT (query_name, batch_id) DO UPDATE" in sql
    assert "attempts = m.attempts + 1" in sql
