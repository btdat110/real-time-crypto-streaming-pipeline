import pytest

from producer.config import ConfigError, load_settings


def test_defaults():
    settings = load_settings({})

    assert settings.symbols == ("BTCUSDT", "ETHUSDT", "SOLUSDT")
    assert settings.source == "binance"
    assert settings.stream_url == (
        "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/solusdt@trade"
    )


def test_reads_and_normalises_values():
    settings = load_settings(
        {
            "SYMBOLS": " btcusdt , ethusdt ,",
            "PRODUCER_SOURCE": "SAMPLE",
            "BINANCE_WS_BASE_URL": "wss://stream.binance.us:9443/",
            "SAMPLE_EVENTS_PER_SECOND": "10.5",
        }
    )

    assert settings.symbols == ("BTCUSDT", "ETHUSDT")
    assert settings.source == "sample"
    assert settings.sample_events_per_second == 10.5
    assert settings.stream_url == "wss://stream.binance.us:9443/stream?streams=btcusdt@trade/ethusdt@trade"


@pytest.mark.parametrize(
    ("env", "error"),
    [
        ({"PRODUCER_SOURCE": "kafka"}, "PRODUCER_SOURCE"),
        ({"SYMBOLS": " , "}, "at least one"),
        ({"SYMBOLS": "BTC/USDT"}, "alphanumeric"),
        ({"SAMPLE_SEED": "x"}, "integer"),
        ({"SAMPLE_DUPLICATE_RATE": "1.5"}, "probability"),
        ({"SAMPLE_LATE_RATE": "-0.1"}, ">= 0"),
        ({"RECONNECT_INITIAL_DELAY_S": "10", "RECONNECT_MAX_DELAY_S": "5"}, "RECONNECT_MAX_DELAY_S"),
        ({"KAFKA_TRADES_TOPIC": "  "}, "required"),
    ],
)
def test_rejects_invalid_values(env, error):
    with pytest.raises(ConfigError, match=error):
        load_settings(env)
