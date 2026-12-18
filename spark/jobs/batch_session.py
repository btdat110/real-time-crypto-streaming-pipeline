"""Small batch SparkSession for scripts that read the data lake back."""

from __future__ import annotations

from pyspark.sql import SparkSession

from spark.config.settings import SparkJobSettings


def build_batch_session(settings: SparkJobSettings, app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(settings.s3_endpoint.startswith("https")))
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
