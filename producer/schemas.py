"""Parsing and validation of Binance trade messages.

The Kafka message format is defined here, so it is the contract between the
producer and the Spark job (spark/... uses the same field names).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

SCHEMA_VERSION = 1

# Binance launched in July 2017; anything earlier is a corrupt timestamp.
MIN_VALID_TIME_MS = 1_498_867_200_000  # 2017-07-01T00:00:00Z
# A trade happens before Binance reports it, so trade_time (T) is never after
# event_time (E). The margin is generous; it only catches corrupt values.
# Timestamps are deliberately not compared with the local clock: inside Docker
# Desktop that clock can fall minutes behind after the laptop sleeps, and a
# "future" check then rejects every real trade (seen in a live run).
MAX_TRADE_AFTER_EVENT_MS = 60 * 1000


class InvalidEventError(ValueError):
    """The message cannot become a TradeEvent. Goes to the dead-letter topic."""


@dataclass(frozen=True)
class TradeEvent:
    symbol: str
    trade_id: int
    # Prices and quantities stay decimal strings end to end. A float would
    # turn 0.1 into 0.1000000000000000055..., and the sums behind VWAP and
    # volume would drift.
    price: str
    quantity: str
    event_time_ms: int
    trade_time_ms: int
    is_buyer_maker: bool
    ingestion_time_ms: int
    source: str = "binance"
    schema_version: int = SCHEMA_VERSION

    def to_json_bytes(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode("utf-8")

    @property
    def key(self) -> bytes:
        return self.symbol.encode("utf-8")


def _positive_decimal(value: Any, field: str) -> str:
    # Binance sends numbers as strings ("65000.01000000"). A JSON number would
    # already have passed through a float, so it is rejected too.
    if not isinstance(value, str):
        raise InvalidEventError(f"{field} must be a decimal string, got {type(value).__name__}")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise InvalidEventError(f"{field} is not a decimal: {value!r}") from exc
    if not number.is_finite() or number <= 0:
        raise InvalidEventError(f"{field} must be a positive finite number, got {value!r}")
    # Normalised form: "65000.01000000" -> "65000.01", "1E+1" -> "10".
    return format(number.normalize(), "f")


def _int_field(value: Any, field: str) -> int:
    # bool is a subclass of int in Python; True must not pass as trade id 1.
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidEventError(f"{field} must be an integer, got {type(value).__name__}")
    return value


def _timestamp_ms(value: Any, field: str) -> int:
    ts = _int_field(value, field)
    if ts < MIN_VALID_TIME_MS:
        raise InvalidEventError(f"{field} is before 2017-07-01 ({ts}); is it in seconds?")
    return ts


def parse_trade(raw: str | bytes, allowed_symbols: tuple[str, ...], now_ms: int) -> TradeEvent | None:
    """Turn one WebSocket message into a TradeEvent.

    Returns None for messages that are valid but are not trades (for example a
    subscription acknowledgement). Raises InvalidEventError for anything that
    looks like a trade but breaks the contract.
    """
    try:
        message = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidEventError(f"Not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise InvalidEventError("Message is not a JSON object")

    # Combined streams wrap the payload: {"stream": "btcusdt@trade", "data": {...}}
    data = message.get("data", message)
    if not isinstance(data, dict):
        raise InvalidEventError("'data' is not a JSON object")
    if "e" not in data and "result" in data:
        return None  # {"result": null, "id": 1}: control message, not a trade
    if data.get("e") != "trade":
        raise InvalidEventError(f"Unexpected event type {data.get('e')!r}")

    missing = [f for f in ("s", "t", "p", "q", "E", "T", "m") if f not in data]
    if missing:
        raise InvalidEventError(f"Missing fields: {missing}")

    symbol = data["s"]
    if not isinstance(symbol, str) or symbol.upper() not in allowed_symbols:
        raise InvalidEventError(f"Symbol {symbol!r} is not one of {allowed_symbols}")

    trade_id = _int_field(data["t"], "trade_id")
    if trade_id < 0:
        raise InvalidEventError(f"trade_id must be >= 0, got {trade_id}")
    if not isinstance(data["m"], bool):
        raise InvalidEventError("is_buyer_maker must be a boolean")

    event_time_ms = _timestamp_ms(data["E"], "event_time")
    trade_time_ms = _timestamp_ms(data["T"], "trade_time")
    if trade_time_ms > event_time_ms + MAX_TRADE_AFTER_EVENT_MS:
        raise InvalidEventError(f"trade_time {trade_time_ms} is after event_time {event_time_ms}")

    return TradeEvent(
        symbol=symbol.upper(),
        trade_id=trade_id,
        price=_positive_decimal(data["p"], "price"),
        quantity=_positive_decimal(data["q"], "quantity"),
        event_time_ms=event_time_ms,
        trade_time_ms=trade_time_ms,
        is_buyer_maker=data["m"],
        ingestion_time_ms=now_ms,
    )


def dead_letter(raw: str | bytes, error: str, now_ms: int, stage: str = "producer") -> bytes:
    """Envelope for the dead-letter topic: keeps the original payload untouched
    so the message can be inspected and replayed later."""
    payload = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    return json.dumps(
        {
            "stage": stage,
            "error": error,
            "failed_at_ms": now_ms,
            "raw_payload": payload,
        },
        separators=(",", ":"),
    ).encode("utf-8")
