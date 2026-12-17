"""Streaming semantics: dedup across micro-batches, watermark, late events,
update output mode and recovery from a checkpoint.

A text file source stands in for Kafka: each file written becomes one
micro-batch (maxFilesPerTrigger=1), which makes batch boundaries deterministic.
"""

import uuid

import pytest

from spark.transformations.aggregations import deduplicate, ohlcv
from spark.transformations.parsing import parse_trades, valid_trades
from tests.spark.conftest import SYMBOLS, trade_json, ts

WATERMARK = "1 minute"


class StreamHarness:
    def __init__(self, spark, tmp_path):
        self.spark = spark
        self.input_dir = tmp_path / "input"
        self.input_dir.mkdir(exist_ok=True)
        self.checkpoint = str(tmp_path / "checkpoint")
        self.outputs: list[tuple[int, list[dict]]] = []
        self.query = None

    def start(self):
        raw = self.spark.readStream.option("maxFilesPerTrigger", 1).text(str(self.input_dir))
        trades = deduplicate(valid_trades(parse_trades(raw, SYMBOLS)), WATERMARK)

        def capture(batch_df, batch_id):
            self.outputs.append((batch_id, [r.asDict() for r in batch_df.collect()]))

        self.query = (
            ohlcv(trades, "1m")
            .writeStream.outputMode("update")
            .foreachBatch(capture)
            .option("checkpointLocation", self.checkpoint)
            .start()
        )

    def send(self, *messages):
        (self.input_dir / f"{uuid.uuid4()}.json").write_text("\n".join(messages) + "\n")
        self.query.processAllAvailable()

    def stop(self):
        self.query.stop()

    def latest(self):
        """Latest emitted value of every window, like an UPSERT into Postgres."""
        table = {}
        for _, rows in self.outputs:
            for row in rows:
                table[(row["symbol"], row["window_start"])] = row
        return table

    def dropped_by_watermark(self):
        return sum(
            op.get("numRowsDroppedByWatermark", 0)
            for progress in self.query.recentProgress
            for op in progress.get("stateOperators", [])
        )


@pytest.fixture
def harness(spark, tmp_path):
    h = StreamHarness(spark, tmp_path)
    h.start()
    yield h
    if h.query.isActive:
        h.stop()


def test_duplicates_late_events_and_watermark(harness):
    harness.send(
        trade_json(1, "2026-01-01T10:00:10", price="100"),
        trade_json(2, "2026-01-01T10:00:20", price="105"),
        trade_json(2, "2026-01-01T10:00:20", price="105"),  # duplicate in the same batch
        trade_json(3, "2026-01-01T10:05:00", price="110"),
    )
    # Watermark after batch 1 = max event time 10:05:00 - 1 minute = 10:04:00.
    harness.send(
        trade_json(3, "2026-01-01T10:05:00", price="110"),  # duplicate from an earlier batch
        trade_json(4, "2026-01-01T10:05:30", price="120"),  # on time
        trade_json(5, "2026-01-01T10:04:30", price="90"),  # late but after the watermark: kept
        trade_json(6, "2026-01-01T10:00:50", price="1"),  # older than the watermark: dropped
    )

    table = harness.latest()
    w1000 = table[("BTCUSDT", ts("2026-01-01T10:00:00"))]
    w1004 = table[("BTCUSDT", ts("2026-01-01T10:04:00"))]
    w1005 = table[("BTCUSDT", ts("2026-01-01T10:05:00"))]

    assert (w1000["trade_count"], w1000["low_price"]) == (2, 100), "late trade 6 must not reach 10:00"
    assert w1004["trade_count"] == 1
    assert (w1005["trade_count"], w1005["open_price"], w1005["close_price"]) == (2, 110, 120)
    assert harness.dropped_by_watermark() == 1


def test_update_mode_emits_only_changed_windows_with_cumulative_values(harness):
    harness.send(trade_json(1, "2026-01-01T10:00:10"), trade_json(2, "2026-01-01T10:01:10"))
    harness.send(trade_json(3, "2026-01-01T10:01:20"))

    batches = [rows for _, rows in harness.outputs if rows]
    assert len(batches) == 2
    second = batches[1]
    # Only the 10:01 window changed, and it carries the full count, not a delta.
    assert [(r["window_start"], r["trade_count"]) for r in second] == [(ts("2026-01-01T10:01:00"), 2)]


def test_restart_resumes_from_checkpoint_with_state(spark, tmp_path):
    first = StreamHarness(spark, tmp_path)
    first.start()
    first.send(trade_json(1, "2026-01-01T10:00:10"), trade_json(2, "2026-01-01T10:00:20"))
    first.stop()

    second = StreamHarness(spark, tmp_path)
    second.start()
    try:
        second.send(
            trade_json(2, "2026-01-01T10:00:20"),  # duplicate of a trade seen before the restart
            trade_json(3, "2026-01-01T10:00:30"),
        )
    finally:
        second.stop()

    # The old file was not reprocessed, the dedup state survived the restart,
    # and the window count continues from the restored aggregation state.
    (rows,) = [rows for _, rows in second.outputs if rows]
    assert [(r["window_start"], r["trade_count"], r["last_trade_id"]) for r in rows] == [
        (ts("2026-01-01T10:00:00"), 3, 3)
    ]
