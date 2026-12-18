"""Spark job settings, read from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

from psycopg.conninfo import make_conninfo


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class SparkJobSettings:
    kafka_bootstrap_servers: str
    trades_topic: str
    dlq_topic: str
    symbols: tuple[str, ...]
    # Where a query with no checkpoint starts reading. A query that has a
    # checkpoint always resumes from the offsets stored in it.
    starting_offsets: str
    # Caps a micro-batch while catching up after downtime, so one huge batch
    # does not run out of memory. It also caps throughput: a query reads at
    # most cap / trigger interval messages per second, so the cap must be
    # above peak rate x trigger interval. The lake query has a longer trigger
    # and therefore its own, larger cap.
    max_offsets_per_trigger: int
    lake_max_offsets_per_trigger: int
    fail_on_data_loss: bool
    watermark_delay: str
    aggregate_trigger: str
    dlq_trigger: str
    aggregate_sink: str
    lake_trigger: str
    lake_raw_path: str
    s3_endpoint: str
    # repr=False keeps secrets out of logs if the settings object is printed.
    s3_access_key: str = field(repr=False)
    s3_secret_key: str = field(repr=False)
    postgres_conninfo: str = field(repr=False)
    checkpoint_dir: str
    spark_master: str
    driver_memory: str
    shuffle_partitions: int
    heartbeat_file: str
    log_level: str

    def checkpoint(self, query_name: str) -> str:
        """Each query gets its own checkpoint directory. Two queries sharing one
        would overwrite each other's offsets and state."""
        return f"{self.checkpoint_dir.rstrip('/')}/{query_name}"


def _get(env: Mapping[str, str], name: str, default: str | None = None) -> str:
    value = env.get(name, default)
    if value is None or not value.strip():
        raise ConfigError(f"{name} is required")
    return value.strip()


def _bool(env: Mapping[str, str], name: str, default: str) -> bool:
    value = _get(env, name, default).lower()
    if value not in ("true", "false"):
        raise ConfigError(f"{name} must be true or false, got {value!r}")
    return value == "true"


def _positive_int(env: Mapping[str, str], name: str, default: str) -> int:
    raw = _get(env, name, default)
    if not raw.isdigit() or int(raw) <= 0:
        raise ConfigError(f"{name} must be a positive integer, got {raw!r}")
    return int(raw)


def load_settings(env: Mapping[str, str] | None = None) -> SparkJobSettings:
    env = os.environ if env is None else env
    symbols = tuple(s.strip().upper() for s in _get(env, "SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(","))
    if not all(symbols):
        raise ConfigError("SYMBOLS contains an empty entry")

    starting_offsets = _get(env, "KAFKA_STARTING_OFFSETS", "earliest")
    if starting_offsets not in ("earliest", "latest"):
        raise ConfigError("KAFKA_STARTING_OFFSETS must be earliest or latest")

    aggregate_sink = _get(env, "AGGREGATE_SINK", "postgres")
    if aggregate_sink not in ("postgres", "console"):
        raise ConfigError(f"AGGREGATE_SINK must be postgres or console, got {aggregate_sink!r}")

    bucket = _get(env, "MINIO_BUCKET", "crypto-lake")
    lake_prefix = _get(env, "LAKE_RAW_PREFIX", "raw/trades").strip("/")

    return SparkJobSettings(
        kafka_bootstrap_servers=_get(env, "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        trades_topic=_get(env, "KAFKA_TRADES_TOPIC", "crypto.trades.raw"),
        dlq_topic=_get(env, "KAFKA_DLQ_TOPIC", "crypto.trades.dlq"),
        symbols=symbols,
        starting_offsets=starting_offsets,
        max_offsets_per_trigger=_positive_int(env, "KAFKA_MAX_OFFSETS_PER_TRIGGER", "100000"),
        lake_max_offsets_per_trigger=_positive_int(env, "LAKE_MAX_OFFSETS_PER_TRIGGER", "1500000"),
        fail_on_data_loss=_bool(env, "KAFKA_FAIL_ON_DATA_LOSS", "false"),
        watermark_delay=_get(env, "WATERMARK_DELAY", "1 minute"),
        aggregate_trigger=_get(env, "AGGREGATE_TRIGGER_INTERVAL", "10 seconds"),
        dlq_trigger=_get(env, "DLQ_TRIGGER_INTERVAL", "30 seconds"),
        aggregate_sink=aggregate_sink,
        lake_trigger=_get(env, "LAKE_TRIGGER_INTERVAL", "5 minutes"),
        lake_raw_path=f"s3a://{bucket}/{lake_prefix}",
        s3_endpoint=_get(env, "S3_ENDPOINT", "http://minio:9000"),
        s3_access_key=_get(env, "MINIO_SPARK_ACCESS_KEY"),
        s3_secret_key=_get(env, "MINIO_SPARK_SECRET_KEY"),
        # make_conninfo quotes values, so a password with spaces or quotes works.
        postgres_conninfo=make_conninfo(
            host=_get(env, "POSTGRES_HOST", "postgres"),
            port=_get(env, "POSTGRES_PORT", "5432"),
            dbname=_get(env, "POSTGRES_DB", "crypto"),
            user=_get(env, "SPARK_DB_USER"),
            password=_get(env, "SPARK_DB_PASSWORD"),
            application_name="spark-streaming",
        ),
        checkpoint_dir=_get(env, "CHECKPOINT_DIR", "/opt/spark/checkpoints"),
        spark_master=_get(env, "SPARK_MASTER", "local[*]"),
        driver_memory=_get(env, "SPARK_DRIVER_MEMORY", "2g"),
        shuffle_partitions=_positive_int(env, "SPARK_SHUFFLE_PARTITIONS", "6"),
        heartbeat_file=_get(env, "HEARTBEAT_FILE", "/tmp/spark-heartbeat"),
        log_level=_get(env, "LOG_LEVEL", "INFO").upper(),
    )
