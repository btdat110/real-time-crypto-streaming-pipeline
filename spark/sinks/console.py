"""Console sink for OHLCV bars: prints each micro-batch to the container log.

Useful for debugging without a database (AGGREGATE_SINK=console). Not durable.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from spark.config.settings import SparkJobSettings


def start_console_query(bars: DataFrame, query_name: str, settings: SparkJobSettings) -> StreamingQuery:
    return (
        bars.writeStream.queryName(query_name)
        # update: each trigger emits only the windows that changed, with their
        # full current values. append would wait until the watermark closes a
        # window, i.e. at least window + watermark delay before anything shows.
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("numRows", 100)
        .option("checkpointLocation", settings.checkpoint(query_name))
        .trigger(processingTime=settings.aggregate_trigger)
        .start()
    )
