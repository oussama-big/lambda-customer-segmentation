import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.ml import PipelineModel
from pyspark.ml.clustering import KMeansModel
from pyspark.ml.feature import VectorAssembler

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "events"
MONGO_URI = "mongodb://mongodb:27017"
MONGO_DB = "lambda_db"
MONGO_COLLECTION = "profil_temps_reel"
MODEL_PATH = "/shared/models/kmeans_model"
CHECKPOINT_PATH = "/shared/checkpoints/streaming_job"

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


def load_kmeans_model():
    """Charge le modèle K-Means sauvegardé par le Membre 1 s'il existe."""
    if not os.path.exists(MODEL_PATH) or len(os.listdir(MODEL_PATH)) <= 1:
        print(f"[INFO] Modèle absent dans {MODEL_PATH}. Mode fallback activé.")
        return None
    try:
        print(f"[INFO] Chargement PipelineModel depuis {MODEL_PATH}...")
        return PipelineModel.load(MODEL_PATH)
    except Exception:
        print(f"[INFO] Chargement KMeansModel depuis {MODEL_PATH}...")
        return KMeansModel.load(MODEL_PATH)


def main():
    spark = (
        SparkSession.builder
        .appName("Lambda-Speed-Layer-Customer-Segmentation")
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    model = load_kmeans_model()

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
                F.when(F.col("event_type") == "purchase", F.col("user_session"))
            ).alias("frequency"),
            F.sum(
                F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)
            ).alias("monetary"),
            F.approx_count_distinct("category_id").alias("distinct_categories"),
        )
    )

    # 4. Calcul des 7 variables RFM & comportementales (Contrat d'interface)
    features_df = (
        windowed_df
        .withColumn("recency", F.lit(0.0))  # Événement actif dans la fenêtre temps réel
        .withColumn("frequency", F.col("frequency").cast("double"))
        .withColumn("monetary", F.coalesce(F.col("monetary"), F.lit(0.0)))
        .withColumn(
            "view_to_purchase_ratio",
            F.col("views_count") / F.greatest(F.col("purchases_count"), F.lit(1))
        )
        .withColumn("distinct_categories", F.col("distinct_categories").cast("double"))
        .withColumn(
            "avg_basket",
            F.col("monetary") / F.greatest(F.col("frequency"), F.lit(1.0))
        )
        .withColumn(
            "cart_abandonment_rate",
            F.greatest(F.lit(0.0), (F.col("carts_count") - F.col("purchases_count")))
            / F.greatest(F.col("carts_count"), F.lit(1))
        )
        .fillna(0.0, subset=FEATURE_COLS)
    )

    # 5. Traitement de chaque micro-batch : Prédiction K-Means + Upsert MongoDB
    def process_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        if model is not None:
            if isinstance(model, KMeansModel):
                assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features", handleInvalid="skip")
                assembled = assembler.transform(batch_df)
                scored_df = model.transform(assembled).withColumnRenamed("prediction", "cluster_id")
            else:
                scored_df = model.transform(batch_df).withColumnRenamed("prediction", "cluster_id")
        else:
            # Fallback temporaire avant intégration du modèle du Membre 1
            scored_df = batch_df.withColumn(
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
                (F.unix_timestamp("updated_at") - F.unix_timestamp("last_ingestion_ts")) * 1000
            )
            .withColumn("source", F.lit("speed"))
            .select(
                "user_id",
                "cluster_id",
                *FEATURE_COLS,
                "updated_at",
                "latency_ms",
                "source"
            )
        )

        # Écriture en Upsert dans MongoDB (un seul document à jour par user_id)
        (
            output_df.write
            .format("mongodb")
            .mode("append")
            .option("database", MONGO_DB)
            .option("collection", MONGO_COLLECTION)
            .option("idFieldList", "user_id")
            .option("operationType", "replace")
            .save()
        )
        print(f"[Batch {batch_id}] {output_df.count()} profils mis à jour dans MongoDB ({MONGO_COLLECTION}).")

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