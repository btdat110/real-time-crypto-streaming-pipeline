"""UPSERT idempotency against the real Postgres of the Compose stack.

Each test works in its own scratch schema with copies of ohlcv_metrics and
sink_commit_metrics (same columns, constraints and indexes), so the real
tables are never touched.
"""

import os
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import psycopg
import pytest

from spark.sinks.postgres import commit_metrics, to_parameters, upsert_bars

pytestmark = pytest.mark.integration


def conninfo(**extra):
    return psycopg.conninfo.make_conninfo(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        **extra,
    )


@pytest.fixture
def conn():
    schema = f"it_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(conninfo(), autocommit=True) as admin:
        admin.execute(f"CREATE SCHEMA {schema}")
        for table in ("ohlcv_metrics", "sink_commit_metrics"):
            admin.execute(f"CREATE TABLE {schema}.{table} (LIKE public.{table} INCLUDING ALL)")
    try:
        # search_path makes the unqualified table name in UPSERT_SQL hit the copy.
        with psycopg.connect(conninfo(options=f"-c search_path={schema}")) as connection:
            yield connection
    finally:
        with psycopg.connect(conninfo(), autocommit=True) as admin:
            admin.execute(f"DROP SCHEMA {schema} CASCADE")


def bar(trade_count=3, close="105", high="110", symbol="BTCUSDT"):
    return {
        "symbol": symbol,
        "window_size": "1m",
        "window_start": datetime(2026, 1, 1, 10, 0),
        "window_end": datetime(2026, 1, 1, 10, 1),
        "open_price": Decimal("100"),
        "high_price": Decimal(high),
        "low_price": Decimal("90"),
        "close_price": Decimal(close),
        "avg_price": Decimal("101"),
        "vwap": Decimal("102.12345678"),
        "volume": Decimal("3"),
        "quote_volume": Decimal("306.37037034"),
        "trade_count": trade_count,
        "first_trade_id": 1,
        "last_trade_id": trade_count,
        "last_trade_time": datetime(2026, 1, 1, 10, 0, 59, 999000),
    }


def rows(conn):
    return conn.execute(
        "SELECT symbol, window_start, trade_count, close_price, vwap, last_trade_time, spark_batch_id "
        "FROM ohlcv_metrics ORDER BY symbol"
    ).fetchall()


def test_replaying_a_micro_batch_does_not_duplicate_rows(conn):
    batch = to_parameters([bar(), bar(symbol="ETHUSDT")], batch_id=4)

    upsert_bars(conn, batch)
    first = rows(conn)
    upsert_bars(conn, batch)  # Spark re-runs batch 4 after a crash

    assert rows(conn) == first
    assert len(first) == 2


def test_values_are_stored_exactly_and_in_utc(conn):
    upsert_bars(conn, to_parameters([bar()], batch_id=1))

    (row,) = rows(conn)
    assert row[1] == datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
    assert row[4] == Decimal("102.12345678")
    assert row[5] == datetime(2026, 1, 1, 10, 0, 59, 999000, tzinfo=UTC)


def test_later_update_of_an_open_window_replaces_the_row(conn):
    upsert_bars(conn, to_parameters([bar(trade_count=3)], batch_id=1))
    upsert_bars(conn, to_parameters([bar(trade_count=5, close="108")], batch_id=2))

    (row,) = rows(conn)
    # 5, not 3 + 5: update mode sends cumulative values.
    assert (row[2], row[3], row[6]) == (5, Decimal("108"), 2)


def test_a_bad_row_rolls_back_the_whole_batch(conn):
    upsert_bars(conn, to_parameters([bar()], batch_id=1))
    # high < low violates ck_ohlcv_high_low.
    bad_batch = to_parameters([bar(trade_count=9, symbol="ETHUSDT"), bar(high="1")], batch_id=2)

    with pytest.raises(psycopg.errors.CheckViolation):
        upsert_bars(conn, bad_batch)

    assert [(r[0], r[2]) for r in rows(conn)] == [("BTCUSDT", 3)]


def test_commit_metrics_are_written_with_the_bars_and_count_replays(conn):
    batch = to_parameters([bar(), bar(symbol="ETHUSDT")], batch_id=4)
    metrics = commit_metrics("ohlcv_1m", 4, batch)

    upsert_bars(conn, batch, metrics)
    upsert_bars(conn, batch, metrics)  # replay of batch 4

    (row,) = conn.execute(
        "SELECT rows_written, attempts, newest_trade_time, committed_at > now() - interval '1 minute' "
        "FROM sink_commit_metrics WHERE query_name = 'ohlcv_1m' AND batch_id = 4"
    ).fetchall()
    assert row == (2, 2, datetime(2026, 1, 1, 10, 0, 59, 999000, tzinfo=UTC), True)


def test_no_commit_metrics_when_the_bars_fail(conn):
    bad_batch = to_parameters([bar(high="1")], batch_id=7)

    with pytest.raises(psycopg.errors.CheckViolation):
        upsert_bars(conn, bad_batch, commit_metrics("ohlcv_1m", 7, bad_batch))

    assert conn.execute("SELECT count(*) FROM sink_commit_metrics").fetchone() == (0,)
