import json
from collections import Counter
from decimal import Decimal

from producer.sample_generator import (
    LATE_BEYOND_WATERMARK_MS,
    LATE_WITHIN_WATERMARK_MS,
    SampleTradeGenerator,
)
from producer.schemas import InvalidEventError, parse_trade

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
START_MS = 1_765_000_000_000


def make(seed=42, **rates):
    return SampleTradeGenerator(SYMBOLS, seed=seed, start_time_ms=START_MS, events_per_second=100, **rates)


def take(generator, n):
    return [generator.next_message() for _ in range(n)]


def test_same_seed_gives_the_same_sequence():
    assert take(make(duplicate_rate=0.1, late_rate=0.1, invalid_rate=0.1), 500) == take(
        make(duplicate_rate=0.1, late_rate=0.1, invalid_rate=0.1), 500
    )


def test_different_seed_gives_a_different_sequence():
    assert take(make(seed=1), 50) != take(make(seed=2), 50)


def test_clean_stream_is_fully_valid_and_ordered_per_symbol():
    now = START_MS + 3_600_000
    events = [parse_trade(m, SYMBOLS, now) for m in take(make(), 1000)]

    assert all(e is not None for e in events)
    for symbol in SYMBOLS:
        ids = [e.trade_id for e in events if e.symbol == symbol]
        times = [e.trade_time_ms for e in events if e.symbol == symbol]
        assert ids == sorted(set(ids)), "trade ids must be unique and increasing"
        assert times == sorted(times)
        assert all(Decimal(e.price) > 0 and Decimal(e.quantity) > 0 for e in events)


def test_event_time_advances_at_the_configured_rate():
    events = [parse_trade(m, SYMBOLS, START_MS + 10**9) for m in take(make(), 100)]

    # 100 events at 100 events/s span one second of simulated time.
    assert events[-1].trade_time_ms - events[0].trade_time_ms == 990


def test_injects_duplicates_late_events_and_invalid_messages():
    now = START_MS + 3_600_000
    messages = take(make(duplicate_rate=0.05, late_rate=0.05, invalid_rate=0.05), 4000)

    invalid, valid = 0, []
    for message in messages:
        try:
            valid.append(parse_trade(message, SYMBOLS, now))
        except InvalidEventError:
            invalid += 1

    keys = Counter((e.symbol, e.trade_id) for e in valid)
    duplicates = sum(count - 1 for count in keys.values())
    # Lateness = how far an event's time is behind the latest time seen so far.
    lags, latest = [], 0
    for event in valid:
        latest = max(latest, event.trade_time_ms)
        lags.append(latest - event.trade_time_ms)
    late_small = sum(
        1 for lag in lags if LATE_WITHIN_WATERMARK_MS - 100 <= lag < LATE_BEYOND_WATERMARK_MS - 100
    )
    late_large = sum(1 for lag in lags if lag >= LATE_BEYOND_WATERMARK_MS - 100)

    # 5% of 4000 = ~200 of each; wide bounds keep the test about behaviour, not luck.
    assert 120 < invalid < 280
    assert 120 < duplicates < 280
    assert late_small > 40 and late_large > 40


def test_duplicates_are_byte_identical_copies():
    messages = take(make(duplicate_rate=0.2), 200)

    trade_keys = [(json.loads(m)["data"]["s"], json.loads(m)["data"]["t"]) for m in messages]
    repeated = [k for k, c in Counter(trade_keys).items() if c > 1]
    assert repeated
    for key in repeated:
        copies = {m for m, k in zip(messages, trade_keys, strict=True) if k == key}
        assert len(copies) == 1


def test_a_later_run_never_reuses_trade_ids():
    def ids(start_time_ms):
        generator = SampleTradeGenerator(
            ("BTCUSDT",), seed=1, start_time_ms=start_time_ms, events_per_second=1000
        )
        return {json.loads(generator.next_message())["data"]["t"] for _ in range(500)}

    first, second = ids(1_700_000_000_000), ids(1_700_000_000_500)

    assert first.isdisjoint(second)
