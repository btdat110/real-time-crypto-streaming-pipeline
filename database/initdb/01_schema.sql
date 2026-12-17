-- Schema for aggregated streaming metrics.
-- Runs once, on the first start of an empty Postgres volume
-- (docker-entrypoint-initdb.d). Re-run with `make reset-db`.

-- 1-minute and 5-minute OHLCV bars produced by Spark Structured Streaming.
-- Spark runs the aggregation in "update" output mode, so the same window is
-- written several times while it is still open. Every write carries the full
-- cumulative state of the window, which is why the sink overwrites rows
-- (UPSERT) instead of adding to them: replaying a micro-batch gives the same row.
CREATE TABLE IF NOT EXISTS ohlcv_metrics (
    symbol            TEXT          NOT NULL,
    window_size       TEXT          NOT NULL,
    window_start      TIMESTAMPTZ   NOT NULL,
    window_end        TIMESTAMPTZ   NOT NULL,
    open_price        NUMERIC(24, 8) NOT NULL,
    high_price        NUMERIC(24, 8) NOT NULL,
    low_price         NUMERIC(24, 8) NOT NULL,
    close_price       NUMERIC(24, 8) NOT NULL,
    avg_price         NUMERIC(24, 8) NOT NULL,
    vwap              NUMERIC(24, 8) NOT NULL,
    -- Base-asset volume (e.g. BTC) and quote-asset volume (USDT = price * qty).
    volume            NUMERIC(32, 8) NOT NULL,
    quote_volume      NUMERIC(38, 8) NOT NULL,
    trade_count       INTEGER       NOT NULL,
    first_trade_id    BIGINT        NOT NULL,
    last_trade_id     BIGINT        NOT NULL,
    last_trade_time   TIMESTAMPTZ   NOT NULL,
    spark_batch_id    BIGINT        NOT NULL,
    updated_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),

    -- One row per symbol, window size and window. This key is what makes the
    -- UPSERT idempotent.
    CONSTRAINT pk_ohlcv_metrics PRIMARY KEY (symbol, window_size, window_start),
    CONSTRAINT ck_ohlcv_window_size CHECK (window_size IN ('1m', '5m')),
    CONSTRAINT ck_ohlcv_window_order CHECK (window_end > window_start),
    CONSTRAINT ck_ohlcv_prices_positive CHECK (low_price > 0),
    CONSTRAINT ck_ohlcv_high_low CHECK (
        high_price >= low_price
        AND open_price BETWEEN low_price AND high_price
        AND close_price BETWEEN low_price AND high_price
        AND vwap BETWEEN low_price AND high_price
    ),
    CONSTRAINT ck_ohlcv_volume CHECK (volume > 0 AND quote_volume > 0),
    CONSTRAINT ck_ohlcv_trade_count CHECK (trade_count > 0)
);

-- Dashboard panels filter on window size and a time range, across all symbols
-- ("latest price of every symbol", "volume over the last hour"). The primary
-- key already serves queries that filter on one symbol first.
CREATE INDEX IF NOT EXISTS ix_ohlcv_window_size_start
    ON ohlcv_metrics (window_size, window_start DESC);

-- One row per Spark micro-batch, written by a StreamingQueryListener.
-- Feeds the throughput, latency, lag and health panels.
CREATE TABLE IF NOT EXISTS streaming_query_metrics (
    query_id                 UUID         NOT NULL,
    run_id                   UUID         NOT NULL,
    query_name               TEXT         NOT NULL,
    batch_id                 BIGINT       NOT NULL,
    batch_timestamp          TIMESTAMPTZ  NOT NULL,
    num_input_rows           BIGINT       NOT NULL,
    input_rows_per_second    DOUBLE PRECISION,
    processed_rows_per_second DOUBLE PRECISION,
    batch_duration_ms        BIGINT,
    -- Sum over partitions of (latest offset in Kafka - offset Spark has read).
    -- Spark keeps offsets in its checkpoint, not in a Kafka consumer group, so
    -- kafka-consumer-groups.sh cannot show this lag.
    kafka_lag_messages       BIGINT,
    -- Rows the sink reported as written. NULL when the sink does not report
    -- it (foreachBatch reports -1, stored as NULL).
    num_output_rows          BIGINT,
    -- Keys held in the state stores (dedup + windows) and late rows dropped
    -- because they arrived behind the watermark.
    state_rows               BIGINT,
    rows_dropped_by_watermark BIGINT,
    -- NULL until the query has seen event-time data.
    watermark                TIMESTAMPTZ,
    recorded_at              TIMESTAMPTZ  NOT NULL DEFAULT now(),

    -- The query id survives restarts and a batch id can be re-run after a
    -- failure, so (query_id, batch_id) identifies a batch.
    CONSTRAINT pk_streaming_query_metrics PRIMARY KEY (query_id, batch_id)
);

CREATE INDEX IF NOT EXISTS ix_streaming_query_metrics_name_ts
    ON streaming_query_metrics (query_name, batch_timestamp DESC);

-- One row per micro-batch the Postgres sink committed, written in the same
-- transaction as the bars. It exists only if the bars of that batch are
-- visible, so committed_at - newest_trade_time is the age of the newest trade
-- at the moment a dashboard could first see it (trade -> Postgres latency).
CREATE TABLE IF NOT EXISTS sink_commit_metrics (
    query_name         TEXT         NOT NULL,
    batch_id           BIGINT       NOT NULL,
    rows_written       INTEGER      NOT NULL,
    -- Newest and oldest last_trade_time among the bars this batch changed.
    newest_trade_time  TIMESTAMPTZ  NOT NULL,
    oldest_trade_time  TIMESTAMPTZ  NOT NULL,
    committed_at       TIMESTAMPTZ  NOT NULL,
    -- How many times this batch was committed. Above 1 means Spark replayed
    -- it after a failure that came after the commit (at-least-once made visible).
    attempts           INTEGER      NOT NULL DEFAULT 1,

    CONSTRAINT pk_sink_commit_metrics PRIMARY KEY (query_name, batch_id)
);

CREATE INDEX IF NOT EXISTS ix_sink_commit_metrics_committed_at
    ON sink_commit_metrics (committed_at DESC);
