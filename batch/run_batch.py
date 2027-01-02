"""Build the batch customer segmentation layer for the Lambda project.

Run inside a Spark container with the MongoDB Spark Connector available:
  spark-submit batch/run_batch.py --input /data/*.csv --sample-fraction 0.05

The script writes date-partitioned Parquet, fits an assembler/scaler/KMeans
PipelineModel, evaluates candidate K values on a bounded sample, and upserts
the resulting customer profiles into MongoDB.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Iterable

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T


FEATURES = [
    "recency",
    "frequency",
    "monetary",
    "view_to_purchase_ratio",
    "distinct_categories",
    "avg_basket",
    "cart_abandonment_rate",
]
INPUT_SCHEMA = T.StructType(
    [
        T.StructField("event_time", T.StringType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("product_id", T.LongType(), True),
        T.StructField("category_id", T.LongType(), True),
        T.StructField("category_code", T.StringType(), True),
        T.StructField("brand", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True),
        T.StructField("user_id", T.LongType(), True),
        T.StructField("user_session", T.StringType(), True),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", nargs="+", required=True, help="CSV path(s) or glob(s)")
    parser.add_argument(
        "--parquet-dir",
        default=os.getenv("BATCH_PARQUET_DIR", "hdfs://namenode:9000/user/root/cosmetics_lambda/events"),
    )
    parser.add_argument("--model-path", default=os.getenv("MODEL_PATH", "/shared/models/kmeans_pipeline"))
    parser.add_argument("--metrics-path", default=os.getenv("BATCH_METRICS_PATH", "/shared/models/kmeans_metrics.json"))
    parser.add_argument("--mongo-uri", default=os.getenv("MONGO_URI", "mongodb://mongodb:27017"))
    parser.add_argument("--mongo-db", default=os.getenv("MONGO_DB", "lambda_db"))
    parser.add_argument("--mongo-collection", default=os.getenv("MONGO_BATCH_COLLECTION", "profil_batch"))
    parser.add_argument("--k-min", type=int, default=int(os.getenv("K_MIN", "2")))
    parser.add_argument("--k-max", type=int, default=int(os.getenv("K_MAX", "8")))
    parser.add_argument("--k", type=int, default=int(os.getenv("K", "5")), help="K used in final model")
    parser.add_argument("--evaluation-rows", type=int, default=100_000)
    parser.add_argument("--sample-fraction", type=float, default=1.0, help="Optional input fraction for a smoke run")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-mongo", action="store_true", help="Fit and export model without MongoDB output")
    return parser.parse_args()


def parse_timestamp(column: F.Column) -> F.Column:
    # Source timestamps are strings such as "2019-10-01 00:00:00 UTC".
    cleaned = F.regexp_replace(F.trim(column), r"\s+UTC$", "")
    return F.coalesce(
        F.to_timestamp(cleaned, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
    )


def read_clean_events(spark: SparkSession, paths: Iterable[str], fraction: float, seed: int) -> DataFrame:
    events = spark.read.option("header", True).schema(INPUT_SCHEMA).csv(list(paths))
    # Apply the optional smoke-run sample before the wide de-duplication shuffle.
    if fraction < 1.0:
        events = events.sample(False, fraction, seed)
    events = (
        events
        .withColumn("event_ts", parse_timestamp(F.col("event_time")))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("user_session", F.trim(F.col("user_session")))
        .withColumn("event_date", F.to_date("event_ts"))
        .filter(F.col("user_id").isNotNull() & F.col("event_ts").isNotNull())
        .filter(F.col("event_type").isin("view", "cart", "purchase", "remove_from_cart"))
        .withColumn(
            "price",
            F.when(F.col("price").isNull() | F.isnan("price") | (F.col("price") < 0), 0.0).otherwise(F.col("price")),
        )
        .dropDuplicates(["event_ts", "event_type", "product_id", "user_id", "user_session"])
    )
    return events


def write_partitioned_parquet(events: DataFrame, destination: str) -> None:
    # Hash-partition on the date first so each day is written by one task,
    # avoiding thousands of tiny date-partition files in a large input run.
    (events.repartition(64, "event_date").write.mode("overwrite").partitionBy("event_date").parquet(destination))


def make_features(events: DataFrame) -> tuple[DataFrame, datetime]:
    reference_row = events.agg(
        F.max("event_ts").alias("reference_ts"), F.min("event_ts").alias("first_event_ts")
    ).first()
    reference_ts = reference_row["reference_ts"]
    if reference_ts is None:
        raise ValueError("No valid events remain after parsing and cleaning.")

    base = events.withColumn("is_purchase", (F.col("event_type") == "purchase").cast("int"))
    purchases = (
        base.filter(F.col("event_type") == "purchase")
        .groupBy("user_id")
        .agg(
            F.countDistinct("user_session").alias("frequency"),
            F.count("*").alias("purchases_count"),
            F.sum("price").alias("monetary"),
            F.max("event_ts").alias("last_purchase_ts"),
        )
    )
    views = base.groupBy("user_id").agg(
        F.sum((F.col("event_type") == "view").cast("long")).alias("views"),
        F.countDistinct(F.when(F.col("event_type").isin("view", "purchase"), F.col("category_id"))).alias("distinct_categories"),
    )
    baskets = (
        base.filter(F.col("event_type").isin("cart", "purchase"))
        .groupBy("user_id", "user_session")
        .agg(
            F.max((F.col("event_type") == "cart").cast("int")).alias("had_cart"),
            F.max((F.col("event_type") == "purchase").cast("int")).alias("had_purchase"),
        )
        .groupBy("user_id")
        .agg(
            F.sum("had_cart").alias("cart_sessions"),
            F.sum(F.when((F.col("had_cart") == 1) & (F.col("had_purchase") == 0), 1).otherwise(0)).alias("abandoned_sessions"),
        )
    )
    users = views.join(purchases, "user_id", "left").join(baskets, "user_id", "left")
    no_purchase_days = F.lit(
        (reference_row["reference_ts"].date() - reference_row["first_event_ts"].date()).days + 1
    ).cast("double")
    features = (
        users.withColumn(
            "recency",
            F.when(F.col("last_purchase_ts").isNull(), no_purchase_days)
            .otherwise(F.datediff(F.to_date(F.lit(reference_ts)), F.to_date("last_purchase_ts")).cast("double")),
        )
        .withColumn("frequency", F.coalesce(F.col("frequency"), F.lit(0)).cast("double"))
        .withColumn("purchases_count", F.coalesce(F.col("purchases_count"), F.lit(0)).cast("double"))
        .withColumn("monetary", F.coalesce(F.col("monetary"), F.lit(0.0)).cast("double"))
        .withColumn(
            "view_to_purchase_ratio",
            F.least(
                F.col("views").cast("double") / F.greatest(F.col("purchases_count"), F.lit(1.0)),
                F.lit(500.0),
            ),
        )
        .withColumn("distinct_categories", F.coalesce(F.col("distinct_categories"), F.lit(0)).cast("double"))
        .withColumn("avg_basket", F.when(F.col("frequency") > 0, F.col("monetary") / F.col("frequency")).otherwise(F.lit(0.0)))
        .withColumn(
            "cart_abandonment_rate",
            F.when(F.col("cart_sessions") > 0, F.col("abandoned_sessions") / F.col("cart_sessions")).otherwise(F.lit(0.0)),
        )
        .select("user_id", *[F.col(name).cast("double").alias(name) for name in FEATURES])
        .na.fill(0.0, subset=FEATURES)
        .dropDuplicates(["user_id"])
    )
    return features, reference_ts


def make_pipeline(k: int, seed: int) -> Pipeline:
    assembler = VectorAssembler(inputCols=FEATURES, outputCol="raw_features", handleInvalid="keep")
    scaler = StandardScaler(inputCol="raw_features", outputCol="scaled_features", withMean=True, withStd=True)
    kmeans = KMeans(featuresCol="scaled_features", predictionCol="cluster_id", k=k, seed=seed, maxIter=50)
    return Pipeline(stages=[assembler, scaler, kmeans])


def comb2(n: int) -> float:
    return (n * (n - 1)) / 2.0


def adjusted_rand_index(contingency_rows: list[tuple[int, int, int]]) -> float:
    """Compute Adjusted Rand Index from (cluster_a, cluster_b, count) tuples."""
    if not contingency_rows:
        return 0.0
    row_sums: dict[int, int] = {}
    col_sums: dict[int, int] = {}
    total = 0
    sum_comb_ij = 0.0
    for c1, c2, cnt in contingency_rows:
        row_sums[c1] = row_sums.get(c1, 0) + cnt
        col_sums[c2] = col_sums.get(c2, 0) + cnt
        total += cnt
        sum_comb_ij += comb2(cnt)
    if total < 2:
        return 1.0
    sum_comb_a = sum(comb2(v) for v in row_sums.values())
    sum_comb_b = sum(comb2(v) for v in col_sums.values())
    comb_n = comb2(total)
    expected = (sum_comb_a * sum_comb_b) / comb_n
    max_index = 0.5 * (sum_comb_a + sum_comb_b)
    denom = max_index - expected
    return 1.0 if denom == 0 else (sum_comb_ij - expected) / denom


def evaluate_stability(
    sample: DataFrame, k: int, base_seed: int, extra_seeds: tuple[int, ...] = (7, 123, 2026)
) -> dict:
    """Measure clustering stability across multiple K-Means random seeds (ARI + silhouette)."""
    evaluator = ClusteringEvaluator(featuresCol="scaled_features", predictionCol="cluster_id", metricName="silhouette")
    base_fitted = make_pipeline(k, base_seed).fit(sample)
    base_pred = base_fitted.transform(sample).select("user_id", F.col("cluster_id").alias("base_cluster")).persist()
    base_sil = float(evaluator.evaluate(base_fitted.transform(sample)))

    runs = [{"seed": base_seed, "silhouette": base_sil, "ari_vs_base": 1.0}]
    ari_scores: list[float] = []
    sil_scores: list[float] = [base_sil]
    try:
        for alt_seed in extra_seeds:
            if alt_seed == base_seed:
                continue
            alt_fitted = make_pipeline(k, alt_seed).fit(sample)
            alt_full = alt_fitted.transform(sample)
            alt_sil = float(evaluator.evaluate(alt_full))
            alt_pred = alt_full.select("user_id", F.col("cluster_id").alias("alt_cluster"))
            contingency = [
                (int(r["base_cluster"]), int(r["alt_cluster"]), int(r["cnt"]))
                for r in base_pred.join(alt_pred, "user_id").groupBy("base_cluster", "alt_cluster").agg(F.count("*").alias("cnt")).collect()
            ]
            ari = float(adjusted_rand_index(contingency))
            ari_scores.append(ari)
            sil_scores.append(alt_sil)
            runs.append({"seed": alt_seed, "silhouette": alt_sil, "ari_vs_base": ari})
    finally:
        base_pred.unpersist()

    mean_ari = sum(ari_scores) / len(ari_scores) if ari_scores else 1.0
    mean_sil = sum(sil_scores) / len(sil_scores)
    std_sil = (sum((s - mean_sil) ** 2 for s in sil_scores) / len(sil_scores)) ** 0.5
    return {
        "k": k,
        "base_seed": base_seed,
        "mean_ari": round(mean_ari, 6),
        "min_ari": round(min(ari_scores), 6) if ari_scores else 1.0,
        "silhouette_mean": round(mean_sil, 6),
        "silhouette_std": round(std_sil, 6),
        "runs": runs,
    }


def evaluate_candidates(sample: DataFrame, k_min: int, k_max: int, seed: int) -> tuple[list[dict], float]:
    rows: list[dict] = []
    evaluator = ClusteringEvaluator(featuresCol="scaled_features", predictionCol="cluster_id", metricName="silhouette")
    best_k, best_score = max(2, k_min), float("-inf")
    for k in range(max(2, k_min), max(k_min, k_max) + 1):
        fitted = make_pipeline(k, seed).fit(sample)
        predictions = fitted.transform(sample)
        cost = fitted.stages[-1].summary.trainingCost
        silhouette = float(evaluator.evaluate(predictions))
        rows.append({"k": k, "training_cost": float(cost), "silhouette": silhouette})
        if silhouette > best_score:
            best_k, best_score = k, silhouette
    return rows, float(best_k)


def segment_labels(cluster_summary: list[dict]) -> dict[int, str]:
    if not cluster_summary:
        return {}
    labels: dict[int, str] = {}
    remaining = []
    for row in cluster_summary:
        cid = int(row["cluster_id"])
        if row["customer_count"] <= 1:
            labels[cid] = "Profil atypique"
        elif row["frequency"] < 0.05 and row["cart_abandonment_rate"] >= 0.5:
            labels[cid] = "Paniers à réactiver"
        elif row["frequency"] < 0.05:
            labels[cid] = "Visiteurs occasionnels"
        else:
            remaining.append(row)

    if remaining:
        by_value = sorted(remaining, key=lambda r: (r["monetary"], r["avg_basket"], r["frequency"]), reverse=True)
        labels[int(by_value[0]["cluster_id"])] = "Fidèles à forte valeur"
        for row in by_value[1:]:
            cid = int(row["cluster_id"])
            if row["cart_abandonment_rate"] >= 0.6 and row["view_to_purchase_ratio"] >= 5.0:
                labels[cid] = "Chasseurs de promotions"
            else:
                labels[cid] = "Acheteurs réguliers"
    return labels


def write_mongo(profiles: DataFrame, uri: str, collection: str, database: str = "lambda_db") -> None:
    (profiles.write.format("mongodb").mode("append")
     .option("connection.uri", uri)
     .option("database", database)
     .option("collection", collection)
     .option("idFieldList", "user_id")
     .option("operationType", "replace")
     .option("upsertDocument", "true")
     .save())


def main() -> None:
    args = parse_args()
    if not (0 < args.sample_fraction <= 1.0):
        raise ValueError("--sample-fraction must be in (0, 1].")
    spark = (SparkSession.builder.appName("cosmetics-lambda-batch")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        events = read_clean_events(spark, args.input, args.sample_fraction, args.seed).persist()
        write_partitioned_parquet(events, args.parquet_dir)
        stored = spark.read.parquet(args.parquet_dir)
        features, reference_ts = make_features(stored)
        features = features.persist()
        row_count = features.count()
        if row_count < 2:
            raise ValueError(f"K-Means needs at least two customers; found {row_count}.")
        eval_sample = features.orderBy(F.rand(args.seed)).limit(args.evaluation_rows).persist()
        evaluations, best_silhouette_k = evaluate_candidates(eval_sample, args.k_min, args.k_max, args.seed)
        stability = evaluate_stability(eval_sample, args.k, args.seed)
        eval_sample.unpersist()
        fitted = make_pipeline(args.k, args.seed).fit(features)
        fitted.write().overwrite().save(args.model_path)

        clustered = fitted.transform(features)
        summaries = (
            clustered.groupBy("cluster_id")
            .agg(*[F.avg(name).alias(name) for name in FEATURES], F.count("*").alias("customer_count"))
            .collect()
        )
        summary_dicts = [row.asDict(recursive=True) for row in summaries]
        labels = segment_labels(summary_dicts)
        label_map = F.create_map(*[x for item in labels.items() for x in (F.lit(item[0]), F.lit(item[1]))])
        timestamp_iso = reference_ts.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        batch_run_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        profiles = (
            clustered.withColumn("segment_label", F.element_at(label_map, F.col("cluster_id")))
            .withColumn("updated_at", F.lit(batch_run_iso).cast("timestamp"))
            .withColumn("source", F.lit("batch"))
            .withColumn("user_id", F.col("user_id").cast("string"))
            .select("user_id", "cluster_id", "segment_label", *FEATURES, "updated_at", "source")
        )
        if not args.skip_mongo:
            write_mongo(profiles, args.mongo_uri, args.mongo_collection, args.mongo_db)

        report = {
            "rows_after_cleaning": events.count(),
            "customer_count": row_count,
            "reference_time_utc": timestamp_iso,
            "batch_completed_utc": batch_run_iso,
            "final_model_k": args.k,
            "best_silhouette_k": int(best_silhouette_k),
            "model_path": args.model_path,
            "evaluations": evaluations,
            "stability": stability,
            "cluster_summary": sorted(summary_dicts, key=lambda row: row["cluster_id"]),
            "segment_labels": {str(key): value for key, value in labels.items()},
        }
        os.makedirs(os.path.dirname(args.metrics_path) or ".", exist_ok=True)
        with open(args.metrics_path, "w", encoding="utf-8") as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2)
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
