"""Raw lake sink on a local directory: same file sink and partitioning as on
MinIO, only the filesystem differs (s3a:// is exercised by the live stack)."""

import uuid

from spark.sinks.data_lake import PARTITION_COLUMNS, with_partition_columns
from spark.transformations.parsing import parse_trades, valid_trades
from spark.transformations.schema import TRADE_COLUMNS
from tests.spark.conftest import SYMBOLS, trade_json


def run_lake_stream(spark, input_dir, output_dir, checkpoint, *messages):
    (input_dir / f"{uuid.uuid4()}.json").write_text("\n".join(messages) + "\n")
    raw = spark.readStream.text(str(input_dir))
    query = (
        with_partition_columns(valid_trades(parse_trades(raw, SYMBOLS)))
        .writeStream.format("parquet")
        .option("path", str(output_dir))
        .partitionBy(*PARTITION_COLUMNS)
        .option("checkpointLocation", str(checkpoint))
        .start()
    )
    query.processAllAvailable()
    query.stop()


def test_partition_layout_schema_and_exactly_once_files(spark, tmp_path):
    input_dir, output_dir, checkpoint = tmp_path / "in", tmp_path / "lake", tmp_path / "chk"
    input_dir.mkdir()

    run_lake_stream(
        spark,
        input_dir,
        output_dir,
        checkpoint,
        trade_json(1, "2026-01-01T09:59:59.999", symbol="BTCUSDT"),
        trade_json(2, "2026-01-01T10:00:00", symbol="BTCUSDT"),
        trade_json(1, "2026-01-01T10:30:00", symbol="ETHUSDT"),
        "not json",
    )
    # Restart with the same checkpoint and one more file.
    run_lake_stream(spark, input_dir, output_dir, checkpoint, trade_json(3, "2026-01-01T10:45:00"))

    dirs = sorted(
        str(p.relative_to(output_dir)) for p in output_dir.glob("trade_date=*/trade_hour=*/symbol=*")
    )
    assert dirs == [
        "trade_date=2026-01-01/trade_hour=10/symbol=BTCUSDT",
        "trade_date=2026-01-01/trade_hour=10/symbol=ETHUSDT",
        "trade_date=2026-01-01/trade_hour=9/symbol=BTCUSDT",
    ]
    assert (output_dir / "_spark_metadata").is_dir()

    lake = spark.read.parquet(str(output_dir))
    # Data columns keep the producer contract; partition columns are appended.
    assert sorted(lake.columns) == sorted(TRADE_COLUMNS + ["trade_date", "trade_hour"])
    # The first file was not written twice after the restart; the invalid row is absent.
    assert lake.count() == 4
    hours = {(r.trade_id, r.symbol, r.trade_hour) for r in lake.collect()}
    assert hours == {(1, "BTCUSDT", 9), (2, "BTCUSDT", 10), (1, "ETHUSDT", 10), (3, "BTCUSDT", 10)}


def test_partition_pruning_reads_only_the_requested_hour(spark, tmp_path):
    input_dir, output_dir, checkpoint = tmp_path / "in", tmp_path / "lake", tmp_path / "chk"
    input_dir.mkdir()
    run_lake_stream(
        spark,
        input_dir,
        output_dir,
        checkpoint,
        trade_json(1, "2026-01-01T09:15:00"),
        trade_json(2, "2026-01-01T10:15:00"),
    )

    query = spark.read.parquet(str(output_dir)).filter("trade_date = '2026-01-01' AND trade_hour = 10")
    plan = query._jdf.queryExecution().executedPlan().toString()

    assert "PartitionFilters" in plan and "trade_hour" in plan
    assert [r.trade_id for r in query.collect()] == [2]
