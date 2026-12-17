"""Schemas for the Kafka message contract (written by producer/schemas.py)."""

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

SUPPORTED_SCHEMA_VERSION = 1

# Explicit schema instead of inference: inference needs to scan data, cannot
# run on a stream, and would silently change types when the data changes.
# price and quantity are strings in the JSON on purpose (exact decimals).
TRADE_JSON_SCHEMA = StructType(
    [
        StructField("symbol", StringType()),
        StructField("trade_id", LongType()),
        StructField("price", StringType()),
        StructField("quantity", StringType()),
        StructField("event_time_ms", LongType()),
        StructField("trade_time_ms", LongType()),
        StructField("is_buyer_maker", BooleanType()),
        StructField("ingestion_time_ms", LongType()),
        StructField("source", StringType()),
        StructField("schema_version", IntegerType()),
        # Filled by from_json (PERMISSIVE mode) when the text is not valid JSON.
        StructField("_corrupt_record", StringType()),
    ]
)

# decimal(18, 8): 10 integer digits and the 8 decimal places Binance uses.
# Keeping both factors at precision 18 makes price * quantity decimal(37, 16),
# which still fits Spark's 38-digit limit without rounding.
PRICE_TYPE = DecimalType(18, 8)
QUANTITY_TYPE = DecimalType(18, 8)

# Columns of a validated trade, in order. Shared by the aggregation and (Phase 4)
# the raw data lake sink, so both see the same schema.
TRADE_COLUMNS = [
    "symbol",
    "trade_id",
    "price",
    "quantity",
    "trade_time",
    "event_time",
    "ingestion_time",
    "is_buyer_maker",
    "source",
    "schema_version",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
]
