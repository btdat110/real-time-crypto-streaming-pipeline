"""JSON parsing, type conversion and validation of trade messages."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from spark.transformations.schema import (
    PRICE_TYPE,
    QUANTITY_TYPE,
    SUPPORTED_SCHEMA_VERSION,
    TRADE_COLUMNS,
    TRADE_JSON_SCHEMA,
)

# Same lower bound as the producer: Binance started in July 2017, so an
# earlier value is corrupt (typically seconds sent where milliseconds belong).
MIN_VALID_TIME_MS = 1_498_867_200_000

_KAFKA_METADATA = {
    "partition": ("kafka_partition", "int"),
    "offset": ("kafka_offset", "bigint"),
    "timestamp": ("kafka_timestamp", "timestamp"),
}


def _ms_to_timestamp(column: str) -> Column:
    # timestamp_millis keeps millisecond precision exactly; dividing by 1000
    # and casting a double could round.
    return F.expr(f"timestamp_millis({column})")


def parse_trades(raw: DataFrame, allowed_symbols: tuple[str, ...]) -> DataFrame:
    """Parse the `value` column of Kafka records (or of any text source).

    Returns every input row with the typed trade columns, plus `raw_value`
    (the original text) and `error` (null when the row is valid). Kafka
    metadata columns are kept when present, for lineage in the data lake.
    """
    df = raw.withColumn("raw_value", F.col("value").cast("string"))
    for source_column, (target, data_type) in _KAFKA_METADATA.items():
        value = F.col(source_column) if source_column in raw.columns else F.lit(None)
        df = df.withColumn(target, value.cast(data_type))

    json = F.from_json(
        "raw_value",
        TRADE_JSON_SCHEMA,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
    )
    df = df.withColumn("j", json)

    # A string that is not a valid decimal (or does not fit decimal(18, 8))
    # becomes null after the cast; the check below turns that into an error.
    typed = df.select(
        "raw_value",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        F.col("j._corrupt_record").alias("corrupt_record"),
        F.col("j.symbol").alias("symbol"),
        F.col("j.trade_id").alias("trade_id"),
        F.col("j.price").alias("price_text"),
        F.col("j.price").cast(PRICE_TYPE).alias("price"),
        F.col("j.quantity").alias("quantity_text"),
        F.col("j.quantity").cast(QUANTITY_TYPE).alias("quantity"),
        F.col("j.trade_time_ms").alias("trade_time_ms"),
        F.col("j.event_time_ms").alias("event_time_ms"),
        F.col("j.ingestion_time_ms").alias("ingestion_time_ms"),
        F.col("j.is_buyer_maker").alias("is_buyer_maker"),
        F.col("j.source").alias("source"),
        F.col("j.schema_version").alias("schema_version"),
    )

    malformed = F.col("raw_value").isNull() | F.col("corrupt_record").isNotNull()
    checks: list[tuple[Column, str]] = [
        (F.col("schema_version").isNull(), "missing schema_version"),
        (F.col("schema_version") != SUPPORTED_SCHEMA_VERSION, "unsupported schema_version"),
        (F.col("symbol").isNull(), "missing symbol"),
        (~F.col("symbol").isin(*allowed_symbols), "unknown symbol"),
        (F.col("trade_id").isNull(), "missing trade_id"),
        (F.col("trade_id") < 0, "negative trade_id"),
        (F.col("price_text").isNull(), "missing price"),
        (F.col("price_text").isNotNull() & F.col("price").isNull(), "price is not a decimal(18,8)"),
        (F.col("price") <= 0, "price must be positive"),
        (F.col("quantity_text").isNull(), "missing quantity"),
        (F.col("quantity_text").isNotNull() & F.col("quantity").isNull(), "quantity is not a decimal(18,8)"),
        (F.col("quantity") <= 0, "quantity must be positive"),
        (F.col("trade_time_ms").isNull(), "missing trade_time_ms"),
        (F.col("trade_time_ms") < MIN_VALID_TIME_MS, "trade_time_ms out of range"),
        (F.col("event_time_ms").isNull(), "missing event_time_ms"),
        (F.col("ingestion_time_ms").isNull(), "missing ingestion_time_ms"),
        (F.col("is_buyer_maker").isNull(), "missing is_buyer_maker"),
    ]
    # concat_ws skips nulls, so only the failed checks end up in the message.
    # A check on a null column evaluates to null (not true), so e.g. a missing
    # price reports "missing price" only, not also "price must be positive".
    field_errors = F.concat_ws("; ", *[F.when(condition, F.lit(message)) for condition, message in checks])
    # Unparseable text has every field null; report that alone, not 15 "missing" errors.
    error = F.when(malformed, F.lit("malformed JSON")).when(field_errors != "", field_errors)

    return typed.withColumn("error", error).select(
        "symbol",
        "trade_id",
        "price",
        "quantity",
        _ms_to_timestamp("trade_time_ms").alias("trade_time"),
        _ms_to_timestamp("event_time_ms").alias("event_time"),
        _ms_to_timestamp("ingestion_time_ms").alias("ingestion_time"),
        "is_buyer_maker",
        "source",
        "schema_version",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_value",
        "error",
    )


def valid_trades(parsed: DataFrame) -> DataFrame:
    return parsed.filter(F.col("error").isNull()).select(*TRADE_COLUMNS)


def invalid_trades(parsed: DataFrame) -> DataFrame:
    return parsed.filter(F.col("error").isNotNull()).select(
        "raw_value", "error", "kafka_partition", "kafka_offset", "kafka_timestamp"
    )
