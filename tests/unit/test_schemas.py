import json

import pytest

from producer.schemas import (
    MAX_TRADE_AFTER_EVENT_MS,
    InvalidEventError,
    dead_letter,
    parse_trade,
)

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
NOW_MS = 1_765_000_000_000


def binance_message(**overrides):
    """A real-shaped combined-stream message, captured from the live API."""
    data = {
        "e": "trade",
        "E": NOW_MS - 5,
        "s": "BTCUSDT",
        "t": 7043851587,
        "p": "45243.05000000",
        "q": "0.00694000",
        "T": NOW_MS - 6,
        "m": True,
        "M": True,
    }
    data.update(overrides)
    return json.dumps({"stream": "btcusdt@trade", "data": data})


def test_parses_valid_trade():
    event = parse_trade(binance_message(), SYMBOLS, NOW_MS)

    assert event is not None
    assert event.symbol == "BTCUSDT"
    assert event.trade_id == 7043851587
    assert event.event_time_ms == NOW_MS - 5
    assert event.trade_time_ms == NOW_MS - 6
    assert event.is_buyer_maker is True
    assert event.ingestion_time_ms == NOW_MS
    assert event.key == b"BTCUSDT"


def test_keeps_decimals_exact_and_normalised():
    event = parse_trade(binance_message(p="0.10000000", q="1E+1"), SYMBOLS, NOW_MS)

    assert event.price == "0.1"
    assert event.quantity == "10"


def test_serialises_to_the_kafka_contract():
    event = parse_trade(binance_message(), SYMBOLS, NOW_MS)

    payload = json.loads(event.to_json_bytes())

    assert payload == {
        "symbol": "BTCUSDT",
        "trade_id": 7043851587,
        "price": "45243.05",
        "quantity": "0.00694",
        "event_time_ms": NOW_MS - 5,
        "trade_time_ms": NOW_MS - 6,
        "is_buyer_maker": True,
        "ingestion_time_ms": NOW_MS,
        "source": "binance",
        "schema_version": 1,
    }


def test_accepts_unwrapped_single_stream_payload():
    data = json.loads(binance_message())["data"]

    assert parse_trade(json.dumps(data), SYMBOLS, NOW_MS) is not None


def test_ignores_subscription_acknowledgement():
    assert parse_trade('{"result": null, "id": 1}', SYMBOLS, NOW_MS) is None


@pytest.mark.parametrize(
    ("raw", "error"),
    [
        ('{"stream": "broken', "Not valid JSON"),
        ("[1, 2]", "not a JSON object"),
        (binance_message(e="aggTrade"), "Unexpected event type"),
        (binance_message(s="DOGEUSDT"), "not one of"),
        (binance_message(p="-1.5"), "positive"),
        (binance_message(p="0"), "positive"),
        (binance_message(p="NaN"), "positive"),
        (binance_message(p="Infinity"), "positive"),
        (binance_message(p="abc"), "not a decimal"),
        (binance_message(p=45243.05), "decimal string"),
        (binance_message(q="0.00000000"), "positive"),
        (binance_message(t="123"), "integer"),
        (binance_message(t=True), "integer"),
        (binance_message(t=-1), ">= 0"),
        (binance_message(m="true"), "boolean"),
        (binance_message(T=(NOW_MS - 6) // 1000), "in seconds"),
        (binance_message(E=NOW_MS, T=NOW_MS + MAX_TRADE_AFTER_EVENT_MS + 1), "after event_time"),
    ],
)
def test_rejects_invalid_messages(raw, error):
    with pytest.raises(InvalidEventError, match=error):
        parse_trade(raw, SYMBOLS, NOW_MS)


def test_rejects_missing_fields():
    message = json.loads(binance_message())
    del message["data"]["q"]
    del message["data"]["T"]

    with pytest.raises(InvalidEventError, match=r"Missing fields: \['q', 'T'\]"):
        parse_trade(json.dumps(message), SYMBOLS, NOW_MS)


def test_accepts_trades_ahead_of_a_local_clock_that_is_behind():
    # Docker Desktop's clock fell ~20 minutes behind after the host slept;
    # real trades must still be accepted with the exchange's timestamps.
    ahead = NOW_MS + 20 * 60 * 1000
    event = parse_trade(binance_message(E=ahead, T=ahead - 3), SYMBOLS, NOW_MS)

    assert event.trade_time_ms == ahead - 3
    assert event.ingestion_time_ms == NOW_MS


def test_dead_letter_keeps_original_payload():
    raw = '{"stream": "broken'

    envelope = json.loads(dead_letter(raw, "Not valid JSON", NOW_MS))

    assert envelope == {
        "stage": "producer",
        "error": "Not valid JSON",
        "failed_at_ms": NOW_MS,
        "raw_payload": raw,
    }
