"""Raw trades -> Parquet files in the MinIO data lake.

Layout: <lake path>/trade_date=YYYY-MM-DD/trade_hour=HH/symbol=XXX/part-*.parquet

This is the raw (bronze) layer: every valid trade as it arrived, before
deduplication, with its Kafka partition and offset for lineage. Duplicates are
kept on purpose: the raw layer is the record of what the pipeline received,
and (symbol, trade_id) lets any reader deduplicate.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from spark.config.settings import SparkJobSettings
from spark.transformations.schema import TRADE_COLUMNS

QUERY_NAME = "raw_trades_to_lake"
PARTITION_COLUMNS = ["trade_date", "trade_hour", "symbol"]


def with_partition_columns(trades: DataFrame) -> DataFrame:
    """Derive the partition columns from the event time (UTC session time zone),
    so a trade lands in the hour it happened, not the hour it was processed."""
    return trades.select(
        *TRADE_COLUMNS,
        F.to_date("trade_time").alias("trade_date"),
        F.hour("trade_time").alias("trade_hour"),
    )


def start_lake_query(trades: DataFrame, settings: SparkJobSettings) -> StreamingQuery:
    # File sink guarantees: files are written under unique names and listed in
    # <path>/_spark_metadata only when the batch commits. Spark readers use that
    # log, so they see each batch exactly once even if a batch was retried.
    # A non-Spark reader that lists the directory could also see files of a
    # failed attempt.
    #
    # File size: one Kafka partition holds one symbol (key = symbol), so each
    # trigger writes about one file per symbol and hour. The trigger interval is
    # the main knob: longer = fewer, bigger files, but later arrival in the lake.
    return (
        with_partition_columns(trades)
        .writeStream.queryName(QUERY_NAME)
        .format("parquet")
        .option("path", settings.lake_raw_path)
        .option("compression", "zstd")
        .partitionBy(*PARTITION_COLUMNS)
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint(QUERY_NAME))
        .trigger(processingTime=settings.lake_trigger)
        .start()
    )
