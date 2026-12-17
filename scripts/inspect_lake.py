"""Summarise the raw trades in the data lake, read back through S3A.

Runs in the Spark image (make lake-stats). Prints the schema, rows per
partition, duplicate (symbol, trade_id) pairs and gaps in trade ids. Binance
trade ids are consecutive per symbol, so a gap means trades that never reached
the lake (for example while the producer was reconnecting).
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.config.settings import load_settings


def main() -> None:
    settings = load_settings()
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("inspect-lake")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Reading the directory written by the streaming file sink goes through its
    # _spark_metadata log, so files of failed batch attempts are ignored.
    lake = spark.read.parquet(settings.lake_raw_path)
    lake.printSchema()

    print("Rows and files per partition")
    (
        # input_file_name() is non-deterministic, so Spark only allows it in a
        # projection, not directly inside an aggregate function.
        lake.withColumn("file", F.input_file_name())
        .groupBy("trade_date", "trade_hour", "symbol")
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("file").alias("files"),
            F.min("trade_time").alias("first_trade"),
            F.max("trade_time").alias("last_trade"),
        )
        .orderBy("trade_date", "trade_hour", "symbol")
        .show(truncate=False)
    )

    duplicates = lake.groupBy("symbol", "trade_id").count().filter("count > 1").count()
    print(f"Duplicate (symbol, trade_id) pairs: {duplicates}")

    previous = F.lag("trade_id").over(Window.partitionBy("symbol").orderBy("trade_id"))
    gaps = (
        lake.select("symbol", "trade_id")
        .distinct()
        .withColumn("missing", F.col("trade_id") - previous - 1)
        .filter("missing > 0")
        .groupBy("symbol")
        .agg(F.count("*").alias("gaps"), F.sum("missing").alias("missing_trade_ids"))
    )
    print("Gaps in trade ids (trades that never reached the lake)")
    gaps.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
