"""Deterministic offline source that speaks the Binance message format.

Same seed and start time give the same message sequence, so the pipeline can
be tested without internet access and test runs can be compared. Messages go
through the same parser as live data, and the generator deliberately mixes in
the problems the pipeline has to handle: duplicates, late events and invalid
messages.
"""

from __future__ import annotations

import json
import random
from decimal import ROUND_HALF_UP, Decimal

# Rough starting prices and the exchange's price tick / quantity step.
_SYMBOL_SPECS: dict[str, tuple[Decimal, Decimal, Decimal]] = {
    "BTCUSDT": (Decimal("65000"), Decimal("0.01"), Decimal("0.00001")),
    "ETHUSDT": (Decimal("3200"), Decimal("0.01"), Decimal("0.0001")),
    "SOLUSDT": (Decimal("150"), Decimal("0.01"), Decimal("0.001")),
}
_DEFAULT_SPEC = (Decimal("100"), Decimal("0.01"), Decimal("0.001"))

# Late events are either inside a typical watermark (accepted by Spark) or far
# outside it (dropped by Spark). Values in milliseconds.
LATE_WITHIN_WATERMARK_MS = 30_000
LATE_BEYOND_WATERMARK_MS = 10 * 60_000

_INVALID_KINDS = ("not_json", "negative_price", "missing_field", "unknown_symbol", "seconds_timestamp")


class SampleTradeGenerator:
    def __init__(
        self,
        symbols: tuple[str, ...],
        *,
        seed: int,
        start_time_ms: int,
        events_per_second: float,
        duplicate_rate: float = 0.0,
        late_rate: float = 0.0,
        invalid_rate: float = 0.0,
    ) -> None:
        self._rng = random.Random(seed)
        self._symbols = symbols
        self._clock_ms = float(start_time_ms)
        self._step_ms = 1000.0 / events_per_second
        self._duplicate_rate = duplicate_rate
        self._late_rate = late_rate
        self._invalid_rate = invalid_rate
        self._prices = {s: _SYMBOL_SPECS.get(s, _DEFAULT_SPEC)[0] for s in symbols}
        # Ids start from the start time, so a restarted generator (a new run
        # with a later start time) never reuses the ids of an earlier run:
        # (symbol, trade_id) stays a unique trade key, as it is on Binance.
        # 1000 ids per millisecond of start time is room for a run of up to
        # 1 million trades per second per symbol before the next start.
        self._next_trade_id = {s: start_time_ms * 1000 for s in symbols}
        self._last_message: dict[str, str] = {}

    def next_message(self) -> str:
        self._clock_ms += self._step_ms
        roll = self._rng.random()
        symbol = self._rng.choice(self._symbols)

        if roll < self._invalid_rate:
            return self._invalid_message(symbol)
        roll -= self._invalid_rate
        if roll < self._duplicate_rate and symbol in self._last_message:
            return self._last_message[symbol]
        roll -= self._duplicate_rate
        late_by_ms = 0
        if roll < self._late_rate:
            late_by_ms = self._rng.choice((LATE_WITHIN_WATERMARK_MS, LATE_BEYOND_WATERMARK_MS))

        message = self._trade_message(symbol, int(self._clock_ms) - late_by_ms)
        if late_by_ms == 0:
            self._last_message[symbol] = message
        return message

    def _trade_message(self, symbol: str, trade_time_ms: int) -> str:
        _, tick, step = _SYMBOL_SPECS.get(symbol, _DEFAULT_SPEC)
        # Random walk with ~0.05% moves per trade, never below one tick.
        drift = Decimal(str(self._rng.gauss(0, 0.0005)))
        price = (self._prices[symbol] * (1 + drift)).quantize(tick, ROUND_HALF_UP)
        price = max(price, tick)
        self._prices[symbol] = price
        quantity = step * self._rng.randint(1, 50_000)

        trade_id = self._next_trade_id[symbol]
        self._next_trade_id[symbol] += 1
        data = {
            "e": "trade",
            "E": trade_time_ms + 1,
            "s": symbol,
            "t": trade_id,
            "p": f"{price:f}",
            "q": f"{quantity:f}",
            "T": trade_time_ms,
            "m": self._rng.random() < 0.5,
            "M": True,
        }
        return json.dumps({"stream": f"{symbol.lower()}@trade", "data": data}, separators=(",", ":"))

    def _invalid_message(self, symbol: str) -> str:
        kind = self._rng.choice(_INVALID_KINDS)
        if kind == "not_json":
            return '{"stream": "broken'
        message = json.loads(self._trade_message(symbol, int(self._clock_ms)))
        data = message["data"]
        if kind == "negative_price":
            data["p"] = "-" + data["p"]
        elif kind == "missing_field":
            del data["q"]
        elif kind == "unknown_symbol":
            data["s"] = "DOGEUSDT"
        elif kind == "seconds_timestamp":
            data["T"] = data["T"] // 1000
        return json.dumps(message, separators=(",", ":"))
