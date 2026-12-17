"""Invalid records from Spark go to the same dead-letter topic as the producer's."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from spark.config.settings import SparkJobSettings

QUERY_NAME = "dlq_invalid_trades"


def to_dead_letter(invalid: DataFrame) -> DataFrame:
    """Same envelope as the producer's dead letters, plus the Kafka position of
    the bad record so it can be found again."""
    return invalid.select(
        F.to_json(
            F.struct(
                F.lit("spark").alias("stage"),
                F.col("error"),
                F.expr("unix_millis(current_timestamp())").alias("failed_at_ms"),
                F.col("raw_value").alias("raw_payload"),
                F.col("kafka_partition"),
                F.col("kafka_offset"),
            )
        ).alias("value")
    )


def start_dlq_query(invalid: DataFrame, settings: SparkJobSettings) -> StreamingQuery:
    # The Kafka sink is at-least-once: if Spark fails after writing a batch but
    # before committing it, the batch is written again on restart. Acceptable
    # for a DLQ that people inspect by hand.
    return (
        to_dead_letter(invalid)
        .writeStream.queryName(QUERY_NAME)
        .format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", settings.dlq_topic)
        .option("checkpointLocation", settings.checkpoint(QUERY_NAME))
        .trigger(processingTime=settings.dlq_trigger)
        .start()
    )
