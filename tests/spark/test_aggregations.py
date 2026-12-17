"""OHLCV logic on static DataFrames (the same functions run on the stream)."""

from decimal import ROUND_HALF_UP, Decimal

from pyspark.sql.types import DecimalType, IntegerType

from spark.transformations.aggregations import ohlcv
from spark.transformations.parsing import parse_trades, valid_trades
from tests.spark.conftest import SYMBOLS, trade_json, ts


def trades(spark, *messages):
    raw = spark.createDataFrame([(m,) for m in messages], "value string")
    return valid_trades(parse_trades(raw, SYMBOLS))


def bars(spark, label, *messages):
    rows = ohlcv(trades(spark, *messages), label).orderBy("symbol", "window_start").collect()
    return [row.asDict() for row in rows]


def test_ohlc_follows_event_time_not_arrival_order(spark):
    # Rows arrive shuffled; the earliest trade must still be the open.
    (bar,) = bars(
        spark,
        "1m",
        trade_json(3, "2026-01-01T10:00:40", price="103"),
        trade_json(1, "2026-01-01T10:00:05", price="101"),
        trade_json(4, "2026-01-01T10:00:59.999", price="99"),
        trade_json(2, "2026-01-01T10:00:20", price="110"),
    )

    assert bar["open_price"] == Decimal("101")
    assert bar["close_price"] == Decimal("99")
    assert bar["high_price"] == Decimal("110")
    assert bar["low_price"] == Decimal("99")
    assert bar["trade_count"] == 4
    assert (bar["first_trade_id"], bar["last_trade_id"]) == (1, 4)
    assert bar["last_trade_time"] == ts("2026-01-01T10:00:59.999")


def test_trade_id_breaks_ties_within_the_same_millisecond(spark):
    (bar,) = bars(
        spark,
        "1m",
        trade_json(11, "2026-01-01T10:00:10.000", price="200"),
        trade_json(10, "2026-01-01T10:00:10.000", price="100"),
        trade_json(12, "2026-01-01T10:00:10.000", price="300"),
    )

    assert bar["open_price"] == Decimal("100")
    assert bar["close_price"] == Decimal("300")


def test_volume_quote_volume_vwap_and_average_are_exact(spark):
    data = [("65000.12", "0.00123"), ("65010.5", "1.5"), ("64999.99", "0.3333")]
    messages = [
        trade_json(i, f"2026-01-01T10:00:{10 + i:02d}", price=p, quantity=q) for i, (p, q) in enumerate(data)
    ]

    (bar,) = bars(spark, "1m", *messages)

    prices = [Decimal(p) for p, _ in data]
    quantities = [Decimal(q) for _, q in data]
    quote = sum(p * q for p, q in zip(prices, quantities, strict=True))
    volume = sum(quantities)
    eight_places = Decimal("0.00000001")
    assert bar["volume"] == volume
    assert bar["quote_volume"] == quote.quantize(eight_places, ROUND_HALF_UP)
    assert bar["vwap"] == (quote / volume).quantize(eight_places, ROUND_HALF_UP)
    assert bar["avg_price"] == (sum(prices) / 3).quantize(eight_places, ROUND_HALF_UP)
    assert bar["low_price"] <= bar["vwap"] <= bar["high_price"]


def test_window_boundaries_are_start_inclusive_end_exclusive(spark):
    result = bars(
        spark,
        "1m",
        trade_json(1, "2026-01-01T10:00:59.999"),
        trade_json(2, "2026-01-01T10:01:00.000"),
    )

    assert [(b["window_start"], b["window_end"], b["trade_count"]) for b in result] == [
        (ts("2026-01-01T10:00:00"), ts("2026-01-01T10:01:00"), 1),
        (ts("2026-01-01T10:01:00"), ts("2026-01-01T10:02:00"), 1),
    ]


def test_five_minute_windows_and_symbols_are_separate(spark):
    result = bars(
        spark,
        "5m",
        trade_json(1, "2026-01-01T10:00:00", symbol="BTCUSDT"),
        trade_json(2, "2026-01-01T10:04:59", symbol="BTCUSDT"),
        trade_json(3, "2026-01-01T10:05:00", symbol="BTCUSDT"),
        trade_json(1, "2026-01-01T10:02:00", symbol="ETHUSDT"),
    )

    assert [(b["symbol"], b["window_size"], b["window_start"], b["trade_count"]) for b in result] == [
        ("BTCUSDT", "5m", ts("2026-01-01T10:00:00"), 2),
        ("BTCUSDT", "5m", ts("2026-01-01T10:05:00"), 1),
        ("ETHUSDT", "5m", ts("2026-01-01T10:00:00"), 1),
    ]


def test_output_types_match_the_postgres_columns(spark):
    schema = ohlcv(trades(spark, trade_json(1, "2026-01-01T10:00:00")), "1m").schema

    types = {field.name: field.dataType for field in schema}
    for column in ("open_price", "high_price", "low_price", "close_price", "avg_price", "vwap"):
        assert types[column] == DecimalType(24, 8)
    assert types["volume"] == DecimalType(32, 8)
    assert types["quote_volume"] == DecimalType(38, 8)
    assert types["trade_count"] == IntegerType()
