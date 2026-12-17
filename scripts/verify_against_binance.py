"""Compare closed OHLCV windows in PostgreSQL with Binance's official klines.

Binance computes klines from the same trade stream, so for every window the
pipeline saw completely, open/high/low/close, volume, quote volume and trade
count must match exactly. A mismatch means lost, duplicated or misordered trades.

Usage (from the repository root, stack running):
    make verify-binance            # windows closed in the last 30 minutes
    make verify-binance minutes=120

Only windows that ended before the watermark could change them are compared.
Windows that overlap a producer restart or a WebSocket reconnect are expected
to differ (Binance does not replay missed trades); the report lists them.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg

BINANCE_REST = os.environ.get("BINANCE_REST_BASE_URL", "https://api.binance.com")
FIELDS = ("open_price", "high_price", "low_price", "close_price", "volume", "quote_volume", "trade_count")
# Kline array positions: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints
KLINE_INDEX = {
    "open_price": 1,
    "high_price": 2,
    "low_price": 3,
    "close_price": 4,
    "volume": 5,
    "quote_volume": 7,
    "trade_count": 8,
}
INTERVAL = {"1m": "1m", "5m": "5m"}


def fetch_kline(symbol: str, interval: str, start: datetime) -> list | None:
    start_ms = int(start.timestamp() * 1000)
    url = f"{BINANCE_REST}/api/v3/klines?symbol={symbol}&interval={interval}&startTime={start_ms}&limit=1"
    with urllib.request.urlopen(url, timeout=10) as response:
        klines = json.load(response)
    return klines[0] if klines and klines[0][0] == start_ms else None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=30, help="look-back window")
    args = parser.parse_args()

    conninfo = psycopg.conninfo.make_conninfo(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["GRAFANA_DB_USER"],
        password=os.environ["GRAFANA_DB_PASSWORD"],
    )
    now = datetime.now(UTC)
    # A window is final once the watermark (max event time - 1 minute) passed
    # its end; 2 minutes of margin covers the delay and the trigger interval.
    with psycopg.connect(conninfo) as conn:
        bars = conn.execute(
            f"""
            SELECT symbol, window_size, window_start, {", ".join(FIELDS)}
            FROM ohlcv_metrics
            WHERE window_end <= %s AND window_start >= %s
            ORDER BY window_start, window_size, symbol
            """,
            (now - timedelta(minutes=2), now - timedelta(minutes=args.minutes)),
        ).fetchall()

    compared, mismatched = 0, []
    for symbol, size, start, *values in bars:
        kline = fetch_kline(symbol, INTERVAL[size], start)
        if kline is None:
            continue
        compared += 1
        ours = dict(zip(FIELDS, values, strict=True))
        diffs = {
            f: (str(ours[f]), kline[KLINE_INDEX[f]])
            for f in FIELDS
            if Decimal(str(ours[f])) != Decimal(str(kline[KLINE_INDEX[f]]))
        }
        if diffs:
            mismatched.append((symbol, size, start.isoformat(), diffs))

    for symbol, size, start, diffs in mismatched:
        ours, theirs = (int(v) for v in diffs.get("trade_count", (0, 0)))
        # Fewer trades than Binance = trades never received (startup, reconnect).
        # More = duplicates got through. Same count but other values differ = a
        # calculation or ordering bug.
        if ours < theirs:
            kind = f"incomplete: missing {theirs - ours} trades"
        elif ours > theirs:
            kind = f"DUPLICATES: {ours - theirs} extra trades"
        else:
            kind = "WRONG VALUES with the same trades"
        print(f"MISMATCH {symbol} {size} {start} [{kind}] {diffs}")
    print(
        f"windows compared: {compared}, matching: {compared - len(mismatched)}, mismatched: {len(mismatched)}"
    )
    return 1 if mismatched or compared == 0 else 0


if __name__ == "__main__":
    sys.exit(main())
