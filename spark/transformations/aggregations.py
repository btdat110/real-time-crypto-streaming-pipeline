"""Deduplication and OHLCV window aggregation."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

# Label stored in Postgres -> Spark window duration.
WINDOWS: dict[str, str] = {"1m": "1 minute", "5m": "5 minutes"}

OUTPUT_PRICE_TYPE = DecimalType(24, 8)
OUTPUT_VOLUME_TYPE = DecimalType(32, 8)
OUTPUT_QUOTE_VOLUME_TYPE = DecimalType(38, 8)


def deduplicate(trades: DataFrame, watermark_delay: str) -> DataFrame:
    """Drop repeated (symbol, trade_id) pairs.

    Binance trade ids are unique per symbol, so (symbol, trade_id) identifies a
    trade. Copies come from producer restarts, replays or a duplicated test
    stream. The watermark bounds the state: a key is remembered until the
    watermark passes its event time, then forgotten. A copy that arrives later
    than that is older than the watermark and dropped by the aggregation anyway.
    """
    return trades.withWatermark("trade_time", watermark_delay).dropDuplicatesWithinWatermark(
        ["symbol", "trade_id"]
    )


def ohlcv(trades: DataFrame, window_label: str) -> DataFrame:
    """OHLCV bars per symbol over tumbling windows of WINDOWS[window_label].

    Open and close come from min/max over a struct that starts with
    (trade_time, trade_id). Structs compare field by field, so this picks the
    first and last trade by event time, with trade_id breaking ties inside the
    same millisecond. first()/last() would instead depend on the order rows
    happen to arrive in a partition, which is not deterministic.
    """
    duration = WINDOWS[window_label]
    ordered = F.struct("trade_time", "trade_id", "price")

    bars = trades.groupBy("symbol", F.window("trade_time", duration).alias("window")).agg(
        F.min(ordered).alias("first_trade"),
        F.max(ordered).alias("last_trade"),
        F.max("price").alias("high_price"),
        F.min("price").alias("low_price"),
        F.avg("price").alias("avg_price"),
        # decimal sums are exact: sum(decimal(18,8)) is decimal(28,8) and
        # sum(price * quantity) is decimal(38,16).
        F.sum("quantity").alias("volume"),
        F.sum(F.col("price") * F.col("quantity")).alias("quote_volume"),
        F.count(F.lit(1)).alias("trade_count"),
        F.min("trade_id").alias("first_trade_id"),
        F.max("trade_id").alias("last_trade_id"),
        F.max("trade_time").alias("last_trade_time"),
    )

    return bars.select(
        "symbol",
        F.lit(window_label).alias("window_size"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("first_trade.price").cast(OUTPUT_PRICE_TYPE).alias("open_price"),
        F.col("high_price").cast(OUTPUT_PRICE_TYPE).alias("high_price"),
        F.col("low_price").cast(OUTPUT_PRICE_TYPE).alias("low_price"),
        F.col("last_trade.price").cast(OUTPUT_PRICE_TYPE).alias("close_price"),
        F.col("avg_price").cast(OUTPUT_PRICE_TYPE).alias("avg_price"),
        # VWAP = sum(price * quantity) / sum(quantity). Spark types
        # decimal(38,16) / decimal(28,8) as decimal(38,8): exact to 8 places,
        # rounded half-up, with no detour through floating point.
        (F.col("quote_volume") / F.col("volume")).cast(OUTPUT_PRICE_TYPE).alias("vwap"),
        F.col("volume").cast(OUTPUT_VOLUME_TYPE).alias("volume"),
        F.col("quote_volume").cast(OUTPUT_QUOTE_VOLUME_TYPE).alias("quote_volume"),
        F.col("trade_count").cast("int").alias("trade_count"),
        "first_trade_id",
        "last_trade_id",
        "last_trade_time",
    )
