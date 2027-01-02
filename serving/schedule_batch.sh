# Periodic batch recompute (writes HDFS Parquet, retrains K-Means, updates MongoDB profil_batch).
# Run from the repo root:
#   docker compose exec -T spark-master sh < serving/schedule_batch.sh
while true; do
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
    /opt/spark-apps/batch/run_batch.py \
    --input "/data/*.csv" \
    --parquet-dir "${BATCH_PARQUET_DIR:-hdfs://namenode:9000/user/root/cosmetics_lambda/events}" \
    --model-path "${MODEL_PATH:-/shared/models/kmeans_pipeline}" \
    --metrics-path "${BATCH_METRICS_PATH:-/shared/models/kmeans_metrics.json}"
  sleep "${BATCH_INTERVAL:-3600}"
done
