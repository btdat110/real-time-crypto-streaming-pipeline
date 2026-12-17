"""Producer settings, read from environment variables only."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

Source = Literal["binance", "sample"]


class ConfigError(ValueError):
    """Raised when an environment variable is missing or invalid."""


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    trades_topic: str
    dlq_topic: str
    symbols: tuple[str, ...]
    source: Source
    binance_ws_base_url: str
    reconnect_initial_delay_s: float
    reconnect_max_delay_s: float
    # A connection must stay up this long before the backoff resets; otherwise
    # a server that accepts and then immediately drops us would be hammered.
    reconnect_reset_after_s: float
    sample_seed: int
    sample_events_per_second: float
    sample_max_events: int
    sample_duplicate_rate: float
    sample_late_rate: float
    sample_invalid_rate: float
    stats_interval_s: float
    heartbeat_file: str
    log_level: str

    @property
    def stream_url(self) -> str:
        """Combined-stream URL: one connection carries every symbol."""
        streams = "/".join(f"{symbol.lower()}@trade" for symbol in self.symbols)
        return f"{self.binance_ws_base_url.rstrip('/')}/stream?streams={streams}"


def _get(env: Mapping[str, str], name: str, default: str | None = None) -> str:
    value = env.get(name, default)
    if value is None or value.strip() == "":
        raise ConfigError(f"Environment variable {name} is required")
    return value.strip()


def _float(env: Mapping[str, str], name: str, default: str, minimum: float = 0.0) -> float:
    raw = _get(env, name, default)
    try:
        value = float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _int(env: Mapping[str, str], name: str, default: str, minimum: int = 0) -> int:
    raw = _get(env, name, default)
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _rate(env: Mapping[str, str], name: str, default: str) -> float:
    value = _float(env, name, default)
    if value > 1.0:
        raise ConfigError(f"{name} is a probability and must be <= 1, got {value}")
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build Settings from `env` (defaults to os.environ) and validate them."""
    env = os.environ if env is None else env

    symbols = tuple(
        s.strip().upper() for s in _get(env, "SYMBOLS", "BTCUSDT,ETHUSDT,SOLUSDT").split(",") if s.strip()
    )
    if not symbols:
        raise ConfigError("SYMBOLS must contain at least one symbol")
    if any(not s.isalnum() for s in symbols):
        raise ConfigError(f"SYMBOLS must be alphanumeric, got {symbols}")

    source = _get(env, "PRODUCER_SOURCE", "binance").lower()
    if source not in ("binance", "sample"):
        raise ConfigError(f"PRODUCER_SOURCE must be 'binance' or 'sample', got {source!r}")

    initial_delay = _float(env, "RECONNECT_INITIAL_DELAY_S", "1", minimum=0.1)
    max_delay = _float(env, "RECONNECT_MAX_DELAY_S", "60", minimum=0.1)
    if max_delay < initial_delay:
        raise ConfigError("RECONNECT_MAX_DELAY_S must be >= RECONNECT_INITIAL_DELAY_S")

    return Settings(
        kafka_bootstrap_servers=_get(env, "KAFKA_BOOTSTRAP_SERVERS", "localhost:9094"),
        trades_topic=_get(env, "KAFKA_TRADES_TOPIC", "crypto.trades.raw"),
        dlq_topic=_get(env, "KAFKA_DLQ_TOPIC", "crypto.trades.dlq"),
        symbols=symbols,
        source=source,  # type: ignore[arg-type]  # checked above
        binance_ws_base_url=_get(env, "BINANCE_WS_BASE_URL", "wss://stream.binance.com:9443"),
        reconnect_initial_delay_s=initial_delay,
        reconnect_max_delay_s=max_delay,
        reconnect_reset_after_s=_float(env, "RECONNECT_RESET_AFTER_S", "30"),
        sample_seed=_int(env, "SAMPLE_SEED", "42"),
        sample_events_per_second=_float(env, "SAMPLE_EVENTS_PER_SECOND", "50", minimum=0.1),
        sample_max_events=_int(env, "SAMPLE_MAX_EVENTS", "0"),
        sample_duplicate_rate=_rate(env, "SAMPLE_DUPLICATE_RATE", "0.02"),
        sample_late_rate=_rate(env, "SAMPLE_LATE_RATE", "0.01"),
        sample_invalid_rate=_rate(env, "SAMPLE_INVALID_RATE", "0.005"),
        stats_interval_s=_float(env, "STATS_INTERVAL_S", "30", minimum=1),
        heartbeat_file=_get(env, "HEARTBEAT_FILE", "/tmp/producer-heartbeat"),
        log_level=_get(env, "LOG_LEVEL", "INFO").upper(),
    )
