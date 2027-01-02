from __future__ import annotations

import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeansModel
from pyspark.ml.feature import VectorAssembler

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "lambda_db")
MONGO_COLLECTION = os.getenv("MONGO_REALTIME_COLLECTION", "profil_temps_reel")
MODEL_PATH = os.getenv("MODEL_PATH", "/shared/models/kmeans_pipeline")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "/shared/checkpoints/streaming_job")

# Schéma exact des messages envoyés par producer.py
EVENT_SCHEMA = StructType([
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("category_id", StringType(), True),
    StructField("category_code", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("user_id", StringType(), True),
    StructField("user_session", StringType(), True),
    StructField("ingestion_time", StringType(), True),
])

FEATURE_COLS = [
    "recency",
    "frequency",
    "monetary",
    "view_to_purchase_ratio",
    "distinct_categories",
    "avg_basket",
    "cart_abandonment_rate",
]


def model_mtime(path: str) -> float | None:
    meta_dir = os.path.join(path, "metadata")
    if not os.path.isdir(meta_dir):
        return None
    return os.path.getmtime(meta_dir)


def load_kmeans_model(path: str = MODEL_PATH):
    """Charge le PipelineModel K-Means sauvegardé par la couche batch s'il existe."""
    if not os.path.isdir(os.path.join(path, "metadata")):
        print(f"[INFO] Modèle absent dans {path}. Mode fallback activé.")
        return None
    try:
        print(f"[INFO] Chargement PipelineModel depuis {path}...")
        return PipelineModel.load(path)
    except Exception as exc:
        print(f"[WARN] Échec PipelineModel ({exc}), tentative KMeansModel depuis {path}...")
        return KMeansModel.load(path)


def main():
    spark = (
        SparkSession.builder
        .appName("Lambda-Speed-Layer-Customer-Segmentation")
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    model_state = {"model": load_kmeans_model(MODEL_PATH), "mtime": model_mtime(MODEL_PATH)}

    # 1. Lecture du flux Kafka
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # 2. Parsing JSON + conversion timestamp pour le watermark
    parsed_df = (
        raw_df.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("user_id").isNotNull())
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss 'UTC'"))
        .withColumn("ingestion_ts", F.to_timestamp("ingestion_time"))
        .filter(F.col("event_ts").isNotNull())
    )

    # 3. Agrégats sur fenêtre glissante (fenêtre 1h, glissement 10min) + Watermark 10min
    windowed_df = (
        parsed_df
        .withWatermark("event_ts", "10 minutes")
        .groupBy(
            F.window("event_ts", "1 hour", "10 minutes"),
            F.col("user_id")
        )
        .agg(
            F.max("event_ts").alias("last_event_ts"),
            F.max("ingestion_ts").alias("last_ingestion_ts"),
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views_count"),
            F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("carts_count"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchases_count"),
            F.approx_count_distinct(
                F.when(F.col("event_type") == "cart", F.col("user_session"))
            ).alias("cart_sessions"),
            F.approx_count_distinct(
                F.when(F.col("event_type") == "purchase", F.col("user_session"))
            ).alias("frequency"),
            F.sum(
                F.when((F.col("event_type") == "purchase") & (F.col("price") > 0), F.col("price")).otherwise(0.0)
            ).alias("monetary"),
            F.approx_count_distinct(
                F.when(F.col("event_type").isin("view", "purchase"), F.col("category_id"))
            ).alias("distinct_categories"),
        )
    )

    # 4. Calcul des 7 variables RFM & comportementales (Contrat d'interface aligné avec Batch)
    features_df = (
        windowed_df
        .withColumn("recency", F.lit(0.0))  # Événement actif dans la fenêtre temps réel
        .withColumn("frequency", F.col("frequency").cast("double"))
        .withColumn("monetary", F.coalesce(F.col("monetary"), F.lit(0.0)).cast("double"))
        .withColumn(
            "view_to_purchase_ratio",
            F.least(
                F.col("views_count").cast("double") / F.greatest(F.col("purchases_count").cast("double"), F.lit(1.0)),
                F.lit(500.0),
            ),
        )
        .withColumn("distinct_categories", F.col("distinct_categories").cast("double"))
        .withColumn(
            "avg_basket",
            F.when(F.col("frequency") > 0, F.col("monetary") / F.col("frequency")).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "cart_abandonment_rate",
            F.when(
                F.col("cart_sessions") > 0,
                F.greatest(F.lit(0.0), (F.col("cart_sessions") - F.col("frequency")).cast("double"))
                / F.col("cart_sessions").cast("double"),
            ).otherwise(F.lit(0.0)),
        )
        .fillna(0.0, subset=FEATURE_COLS)
    )

    # 5. Traitement de chaque micro-batch : Déduplication fenêtre + Prédiction K-Means + Upsert MongoDB
    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        # Rechargement automatique du modèle si le batch périodique l'a mis à jour
        current_mtime = model_mtime(MODEL_PATH)
        if current_mtime is not None and current_mtime != model_state["mtime"]:
            model_state["model"] = load_kmeans_model(MODEL_PATH)
            model_state["mtime"] = current_mtime
        model = model_state["model"]

        # Un événement appartient à 6 fenêtres glissantes (1h / 10min) : ne garder que la fenêtre la plus récente par user_id
        latest_window = Window.partitionBy("user_id").orderBy(
            F.col("window.end").desc(),
            F.col("last_event_ts").desc(),
        )
        dedup_df = (
            batch_df
            .withColumn("_rn", F.row_number().over(latest_window))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        if model is not None:
            if isinstance(model, KMeansModel):
                assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol=model.getFeaturesCol(), handleInvalid="keep")
                assembled = assembler.transform(dedup_df)
                scored_df = model.transform(assembled)
            else:
                scored_df = model.transform(dedup_df)
            if "cluster_id" not in scored_df.columns and "prediction" in scored_df.columns:
                scored_df = scored_df.withColumnRenamed("prediction", "cluster_id")
        else:
            # Fallback temporaire si aucun modèle batch n'est encore présent
            scored_df = dedup_df.withColumn(
                "cluster_id",
                F.when(F.col("monetary") > 50, F.lit(2))
                 .when(F.col("carts_count") > 0, F.lit(1))
                 .otherwise(F.lit(0))
            )

        output_df = (
            scored_df
            .withColumn("updated_at", F.current_timestamp())
            .withColumn(
                "latency_ms",
                F.greatest(
                    F.lit(0.0),
                    (F.col("updated_at").cast("double") - F.col("last_ingestion_ts").cast("double")) * 1000.0,
                ).cast("long"),
            )
            .withColumn("source", F.lit("speed"))
            .select(
                "user_id",
                F.col("cluster_id").cast("int").alias("cluster_id"),
                *FEATURE_COLS,
                "updated_at",
                "latency_ms",
                "source"
            )
            .persist()
        )

        try:
            row_count = output_df.count()
            # Écriture en Upsert dans MongoDB (un seul document à jour par user_id)
            (
                output_df.write
                .format("mongodb")
                .mode("append")
                .option("database", MONGO_DB)
                .option("collection", MONGO_COLLECTION)
                .option("idFieldList", "user_id")
                .option("operationType", "replace")
                .option("upsertDocument", "true")
                .save()
            )
            print(f"[Batch {batch_id}] {row_count} profils mis à jour dans MongoDB ({MONGO_COLLECTION}).")
        finally:
            output_df.unpersist()

    # 6. Lancement du streaming
    query = (
        features_df.writeStream
        .outputMode("update")
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()