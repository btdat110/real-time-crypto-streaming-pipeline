"""Spark tests run in the Spark image (make test-spark): they need Java and PySpark."""

import json
import os
import time
from datetime import UTC, datetime

import pytest
from pyspark.sql import SparkSession

# collect() turns timestamps into naive datetimes in the Python process's local
# time zone; pin it so expected values can be written in UTC.
os.environ["TZ"] = "UTC"
time.tzset()

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def ms(text: str) -> int:
    """'2026-01-01T10:00:30.250' (UTC) -> epoch milliseconds."""
    return int(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp() * 1000)


def ts(text: str) -> datetime:
    """UTC time as the naive datetime that collect() returns."""
    return datetime.fromisoformat(text)


def trade_json(
    trade_id: int,
    time_text: str,
    price: str = "100",
    quantity: str = "1",
    symbol: str = "BTCUSDT",
    **overrides,
) -> str:
    """A message in the producer's Kafka format (see producer/schemas.py)."""
    trade_ms = ms(time_text)
    payload = {
        "symbol": symbol,
        "trade_id": trade_id,
        "price": price,
        "quantity": quantity,
        "event_time_ms": trade_ms + 1,
        "trade_time_ms": trade_ms,
        "is_buyer_maker": False,
        "ingestion_time_ms": trade_ms + 50,
        "source": "test",
        "schema_version": 1,
    }
    payload.update(overrides)
    return json.dumps({k: v for k, v in payload.items() if v is not None})
