# Periodic batch recompute. Run from the repo root:
#   docker compose exec -T spark-master sh < serving/schedule_batch.sh
while true; do
  /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
    /opt/spark-apps/batch/run_batch.py --input "/data/*.csv" \
    --model-path /shared/models/kmeans_pipeline
  sleep "${BATCH_INTERVAL:-3600}"
done
