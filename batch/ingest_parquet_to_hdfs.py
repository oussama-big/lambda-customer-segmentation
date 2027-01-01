"""Copy the completed local, partitioned Parquet dataset to an HDFS URI."""

import argparse
import os

from pyspark.sql import SparkSession


def main() -> None:
    hdfs_uri = os.getenv("HDFS_URI", "hdfs://namenode:9000").rstrip("/")
    events_path = os.getenv("HDFS_EVENTS_PATH", "/user/root/cosmetics_lambda/events")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default=os.getenv("BATCH_PARQUET_SOURCE", "/data/full/parquet/events"))
    parser.add_argument(
        "--destination",
        default=os.getenv("BATCH_PARQUET_HDFS_URI", f"{hdfs_uri}/{events_path.lstrip('/')}"),
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("cosmetics-lambda-parquet-to-hdfs").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        data = spark.read.parquet(args.source)
        if "event_date" not in data.columns:
            raise ValueError("Source Parquet must contain the event_date partition column.")
        (data.repartition(64, "event_date").write.mode("overwrite").partitionBy("event_date").parquet(args.destination))
        print(f"Wrote partitioned Parquet to {args.destination}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
