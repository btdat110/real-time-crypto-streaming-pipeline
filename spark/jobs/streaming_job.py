"""Streaming job: Kafka trades -> validation -> raw lake + dedup -> 1m/5m OHLCV.

Run with `python -m spark.jobs.streaming_job` (the container's entrypoint).
Every output is a separate streaming query with its own checkpoint:

    dlq_invalid_trades  invalid records -> Kafka dead-letter topic
    raw_trades_to_lake  valid trades -> Parquet in MinIO
    ohlcv_1m, ohlcv_5m  OHLCV bars -> PostgreSQL (or console)
"""

from __future__ import annotations

import contextlib
import logging
import signal
import sys
import threading

from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from spark.config.settings import ConfigError, SparkJobSettings, load_settings
from spark.jobs.progress_listener import ProgressListener, summarize_error
from spark.logging_setup import configure_logging
from spark.sinks.console import start_console_query
from spark.sinks.data_lake import start_lake_query
from spark.sinks.kafka_dlq import start_dlq_query
from spark.sinks.postgres import start_postgres_query
from spark.sinks.query_metrics import QueryMetricsWriter
from spark.transformations.aggregations import WINDOWS, deduplicate, ohlcv
from spark.transformations.parsing import invalid_trades, parse_trades, valid_trades

logger = logging.getLogger("spark.job")


def build_spark_session(settings: SparkJobSettings) -> SparkSession:
    return (
        SparkSession.builder.appName("crypto-trades-streaming")
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.driver_memory)
        # Default is 200. Each stateful operator keeps one state store per
        # shuffle partition and every micro-batch runs that many tasks, so 200
        # would mean hundreds of tiny tasks for three symbols. This number is
        # fixed in the checkpoint after the first run and cannot change later.
        .config("spark.sql.shuffle.partitions", str(settings.shuffle_partitions))
        # Window boundaries and printed timestamps in UTC, regardless of host.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        # S3A connector for MinIO. Path-style URLs (http://minio:9000/bucket/key)
        # because MinIO in Docker has no per-bucket DNS names.
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(settings.s3_endpoint.startswith("https")))
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, settings: SparkJobSettings, max_offsets_per_trigger: int) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.trades_topic)
        .option("startingOffsets", settings.starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        # false: if Kafka already deleted offsets Spark has not read (Spark was
        # down longer than the topic retention), log a warning and continue
        # from the earliest available offset instead of stopping the job.
        .option("failOnDataLoss", str(settings.fail_on_data_loss).lower())
        .load()
    )


def start_queries(spark: SparkSession, settings: SparkJobSettings) -> list[StreamingQuery]:
    parsed = parse_trades(read_kafka(spark, settings, settings.max_offsets_per_trigger), settings.symbols)
    trades = valid_trades(parsed)
    # Every query has its own Kafka source anyway; the lake query gets one with
    # a larger per-batch cap because it triggers only every few minutes.
    lake_source = read_kafka(spark, settings, settings.lake_max_offsets_per_trigger)
    queries = [
        start_dlq_query(invalid_trades(parsed), settings),
        start_lake_query(valid_trades(parse_trades(lake_source, settings.symbols)), settings),
    ]

    start_bar_query = start_postgres_query if settings.aggregate_sink == "postgres" else start_console_query
    deduped = deduplicate(trades, settings.watermark_delay)
    for label in WINDOWS:
        queries.append(start_bar_query(ohlcv(deduped, label), f"ohlcv_{label}", settings))
    return queries


def run(settings: SparkJobSettings) -> int:
    spark = build_spark_session(settings)
    spark.sparkContext.setLogLevel("WARN")
    # Query metrics go to the same Postgres as the bars; with the console sink
    # (debugging without Postgres) they are only logged.
    metrics_writer = (
        QueryMetricsWriter(settings.postgres_conninfo) if settings.aggregate_sink == "postgres" else None
    )
    if metrics_writer is not None:
        metrics_writer.start()
    spark.streams.addListener(ProgressListener(settings.heartbeat_file, metrics_writer))

    stop_requested = threading.Event()

    def request_stop(signum: int, _frame: object) -> None:
        logger.info("Stop requested", extra={"signal": signal.Signals(signum).name})
        stop_requested.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    queries = start_queries(spark, settings)
    logger.info("Streaming queries started", extra={"queries": [q.name for q in queries]})

    exit_code = 0
    try:
        # Wake up regularly instead of blocking forever, so a stop request is
        # handled from this thread and not from inside the signal handler.
        while not stop_requested.is_set():
            # Raises when a query died with an error; that case is reported below.
            with contextlib.suppress(StreamingQueryException):
                spark.streams.awaitAnyTermination(timeout=5)
            failed = [q for q in queries if not q.isActive]
            if failed:
                for query in failed:
                    error = query.exception()
                    logger.error(
                        "Query stopped unexpectedly",
                        extra={
                            "query_name": query.name,
                            "error": summarize_error(str(error) if error else None),
                        },
                    )
                # Non-zero exit: Docker restarts the container (restart: on-failure)
                # and every query resumes from its checkpoint, replaying the
                # batch that failed.
                exit_code = 1
                break
    finally:
        # Stopping a query interrupts its current batch. That is safe: the
        # batch was not committed to the checkpoint, so it runs again on restart.
        for query in queries:
            if query.isActive:
                query.stop()
        if metrics_writer is not None:
            metrics_writer.close()
        spark.stop()
        logger.info("Spark job stopped", extra={"exit_code": exit_code})
    return exit_code


def main() -> None:
    try:
        settings = load_settings()
    except ConfigError as exc:
        configure_logging()
        logger.critical("Invalid configuration", extra={"error": str(exc)})
        sys.exit(2)
    configure_logging(settings.log_level)
    sys.exit(run(settings))


if __name__ == "__main__":
    main()
