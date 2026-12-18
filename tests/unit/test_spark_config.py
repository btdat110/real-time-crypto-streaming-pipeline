"""Spark job settings: defaults, validation and secrets."""

import pytest

from spark.config.settings import ConfigError, load_settings

REQUIRED = {
    "MINIO_SPARK_ACCESS_KEY": "spark-lake-writer",
    "MINIO_SPARK_SECRET_KEY": "secret-key",
    "SPARK_DB_USER": "spark_writer",
    "SPARK_DB_PASSWORD": "db-password",
}


def test_defaults_keep_every_query_above_its_expected_rate():
    settings = load_settings(REQUIRED)

    # Throughput ceiling = cap / trigger interval. Bars: 10 s trigger, lake: 5 min.
    assert settings.aggregate_trigger == "10 seconds"
    assert settings.max_offsets_per_trigger / 10 >= 10_000
    assert settings.lake_trigger == "5 minutes"
    assert settings.lake_max_offsets_per_trigger / 300 >= 5_000
    assert settings.lake_raw_path == "s3a://crypto-lake/raw/trades"


def test_each_query_gets_its_own_checkpoint():
    settings = load_settings(REQUIRED)

    assert settings.checkpoint("ohlcv_1m") != settings.checkpoint("ohlcv_5m")
    assert settings.checkpoint("ohlcv_1m").endswith("/ohlcv_1m")


@pytest.mark.parametrize("name", sorted(REQUIRED))
def test_credentials_are_required(name):
    env = {k: v for k, v in REQUIRED.items() if k != name}

    with pytest.raises(ConfigError, match=name):
        load_settings(env)


@pytest.mark.parametrize(
    ("name", "value"),
    [("LAKE_MAX_OFFSETS_PER_TRIGGER", "0"), ("KAFKA_STARTING_OFFSETS", "middle"), ("AGGREGATE_SINK", "s3")],
)
def test_invalid_values_are_rejected(name, value):
    with pytest.raises(ConfigError):
        load_settings({**REQUIRED, name: value})


def test_secrets_are_not_in_the_repr():
    text = repr(load_settings(REQUIRED))

    assert "secret-key" not in text
    assert "db-password" not in text
