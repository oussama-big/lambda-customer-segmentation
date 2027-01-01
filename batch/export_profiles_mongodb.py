"""Apply the saved batch PipelineModel and upsert profiles into MongoDB."""

import argparse
import os
from datetime import timezone

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from run_batch import FEATURES, make_features, segment_labels, write_mongo


def main() -> None:
    hdfs_uri = os.getenv("HDFS_URI", "hdfs://namenode:9000").rstrip("/")
    events_path = os.getenv("HDFS_EVENTS_PATH", "/user/root/cosmetics_lambda/events")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--events-path",
        default=os.getenv("BATCH_EVENTS_URI", f"{hdfs_uri}/{events_path.lstrip('/')}"),
    )
    parser.add_argument("--model-path", default=os.getenv("MODEL_PATH", "/shared/models/kmeans_model"))
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://mongodb:27017"))
    parser.add_argument("--mongo-db", default=os.getenv("MONGO_DB", "lambda_db"))
    parser.add_argument("--mongo-collection", default=os.getenv("MONGO_BATCH_COLLECTION", "profil_batch"))
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("cosmetics-lambda-batch-mongodb-export")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = spark.read.parquet(args.events_path)
        features, reference_ts = make_features(events)
        features = features.persist()
        pipeline = PipelineModel.load(args.model_path)
        clustered = pipeline.transform(features)
        summaries = (
            clustered.groupBy("cluster_id")
            .agg(*[F.avg(name).alias(name) for name in FEATURES], F.count("*").alias("customer_count"))
            .collect()
        )
        labels = segment_labels([row.asDict(recursive=True) for row in summaries])
        label_map = F.create_map(*[x for item in labels.items() for x in (F.lit(item[0]), F.lit(item[1]))])
        updated_at = reference_ts.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        profiles = (
            clustered.withColumn("segment_label", F.element_at(label_map, F.col("cluster_id")))
            .withColumn("updated_at", F.lit(updated_at).cast("timestamp"))
            .withColumn("source", F.lit("batch"))
            .withColumn("user_id", F.col("user_id").cast("string"))
            .select("user_id", "cluster_id", "segment_label", *FEATURES, "updated_at", "source")
        )
        write_mongo(profiles, args.mongo_uri, args.mongo_collection, args.mongo_db)
        print(f"Upserted {features.count()} batch profiles into {args.mongo_uri}/{args.mongo_db}/{args.mongo_collection}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
