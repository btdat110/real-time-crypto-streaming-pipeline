from decimal import Decimal

import pytest

from spark.transformations.parsing import invalid_trades, parse_trades, valid_trades
from spark.transformations.schema import TRADE_COLUMNS
from tests.spark.conftest import SYMBOLS, trade_json, ts


def parse(spark, *values):
    raw = spark.createDataFrame([(v,) for v in values], "value string")
    return parse_trades(raw, SYMBOLS)


def test_valid_trade_is_typed_exactly(spark):
    row = valid_trades(
        parse(spark, trade_json(42, "2026-01-01T10:00:30.250", price="45243.05000000", quantity="0.00694"))
    ).collect()[0]

    assert row.symbol == "BTCUSDT"
    assert row.trade_id == 42
    assert row.price == Decimal("45243.05000000")
    assert row.quantity == Decimal("0.00694000")
    # Milliseconds survive the conversion exactly.
    assert row.trade_time == ts("2026-01-01T10:00:30.250")
    assert row.event_time == ts("2026-01-01T10:00:30.251")
    assert row.ingestion_time == ts("2026-01-01T10:00:30.300")


def test_valid_trades_have_the_shared_column_order(spark):
    assert valid_trades(parse(spark, trade_json(1, "2026-01-01T10:00:00"))).columns == TRADE_COLUMNS


def test_kafka_metadata_is_null_without_kafka(spark):
    row = valid_trades(parse(spark, trade_json(1, "2026-01-01T10:00:00"))).collect()[0]

    assert (row.kafka_partition, row.kafka_offset, row.kafka_timestamp) == (None, None, None)


def test_kafka_metadata_is_kept(spark):
    raw = spark.createDataFrame(
        [(trade_json(1, "2026-01-01T10:00:00").encode(), 3, 1234)],
        "value binary, partition int, offset long",
    )

    row = valid_trades(parse_trades(raw, SYMBOLS)).collect()[0]

    assert (row.kafka_partition, row.kafka_offset) == (3, 1234)


def test_malformed_json_reports_one_error(spark):
    row = invalid_trades(parse(spark, '{"symbol": "BTC')).collect()[0]

    assert row.error == "malformed JSON"
    assert row.raw_value == '{"symbol": "BTC'


@pytest.mark.parametrize(
    ("overrides", "error"),
    [
        ({"symbol": "DOGEUSDT"}, "unknown symbol"),
        ({"symbol": None}, "missing symbol"),
        ({"trade_id": -1}, "negative trade_id"),
        ({"price": "-5"}, "price must be positive"),
        ({"price": "0"}, "price must be positive"),
        ({"price": "abc"}, "price is not a decimal(18,8)"),
        # 11 integer digits do not fit decimal(18, 8).
        ({"price": "12345678901.5"}, "price is not a decimal(18,8)"),
        ({"price": None}, "missing price"),
        ({"quantity": "0"}, "quantity must be positive"),
        ({"trade_time_ms": 1_700_000_000}, "trade_time_ms out of range"),
        ({"event_time_ms": None}, "missing event_time_ms"),
        ({"is_buyer_maker": None}, "missing is_buyer_maker"),
        ({"schema_version": 2}, "unsupported schema_version"),
        ({"schema_version": None}, "missing schema_version"),
    ],
)
def test_invalid_fields(spark, overrides, error):
    fields = dict(overrides)
    trade_id = fields.pop("trade_id", 1)
    row = invalid_trades(parse(spark, trade_json(trade_id, "2026-01-01T10:00:00", **fields))).collect()[0]

    assert row.error == error


def test_several_errors_are_all_reported(spark):
    message = trade_json(1, "2026-01-01T10:00:00", symbol="XYZ", price="-1", quantity="0")

    row = invalid_trades(parse(spark, message)).collect()[0]

    assert row.error == "unknown symbol; price must be positive; quantity must be positive"


def test_valid_and_invalid_split_is_complete(spark):
    parsed = parse(
        spark, trade_json(1, "2026-01-01T10:00:00"), "not json", trade_json(2, "2026-01-01T10:00:01")
    )

    assert valid_trades(parsed).count() == 2
    assert invalid_trades(parsed).count() == 1
