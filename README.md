# Segmentation Clients en Temps Réel — Architecture Lambda

Projet de fin de module Big Data (2026–2027) : segmentation client hybride combinant une **couche Batch** (HDFS, PySpark, Spark MLlib K-Means), une **couche Speed** (Producer Python, Kafka, Spark Structured Streaming), une **Serving Layer** (MongoDB avec fusion à la lecture) et un **dashboard Streamlit**, orchestrés par Docker Compose.

## Architecture du projet

```text
CSV (Kaggle Cosmetics Shop)
 ├── Couche Batch  : HDFS (Parquet partitionné par date) -> PySpark (nettoyage + 7 variables RFM) -> K-Means (PipelineModel) -> MongoDB (profil_batch)
 ├── Couche Speed  : Producer Python -> Kafka (topic 'events', 3 partitions par user_id) -> Spark Structured Streaming (fenêtre 1h/10min + watermark 10min) -> MongoDB (profil_temps_reel)
 └── Serving & UI  : Fusion à la lecture (temps réel prioritaire si plus récent, sinon batch) -> Dashboard Streamlit (port 8501)
```

## 1. Prérequis
- Docker Desktop (avec Docker Compose v2)
- Python 3.10+ (pour exécuter le producer Kafka et les tests unitaires en local)
- Dataset Kaggle (**eCommerce Events History in Cosmetics Shop**, octobre 2019 – février 2020) placé dans `data/` (fichiers `*.csv`, non versionnés sur Git)

## 2. Démarrer l'infrastructure

```bash
docker compose up -d --build
```

Interfaces disponibles après démarrage :
- **Dashboard Streamlit** : http://localhost:8501
- **Spark Master UI** : http://localhost:8080
- **HDFS NameNode UI** : http://localhost:9870
- **Kafka (hôte)** : `localhost:29092` (topic `events` créé automatiquement avec 3 partitions)
- **MongoDB** : `mongodb://localhost:27017` (base `lambda_db`, collections `profil_batch` et `profil_temps_reel`)

## 3. Lancer la couche Batch (HDFS + K-Means + MongoDB)

Le job batch nettoie les CSV, écrit le Parquet partitionné par `event_date` sur HDFS, calcule les 7 variables RFM/comportementales, évalue `k` (coude, silhouette et stabilité ARI multi-graines), sauvegarde le `PipelineModel` dans `/shared/models/kmeans_pipeline` et met à jour `lambda_db.profil_batch` :

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /opt/spark-apps/batch/run_batch.py \
  --input "/data/*.csv" \
  --k 5
```

*(Pour un test rapide sur un échantillon de 5 %, ajoutez `--sample-fraction 0.05`.)*

### Recalcul batch périodique (réconciliation Lambda)

Pour lancer la boucle de recalcul périodique (par défaut toutes les heures, configurable via `BATCH_INTERVAL`) :

```bash
docker compose exec -T spark-master sh < serving/schedule_batch.sh
```

## 4. Lancer la couche Speed (Streaming + Producer Kafka)

### 4.1 Démarrer le job Spark Structured Streaming

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /opt/spark-apps/streaming/spark_job/streaming_job.py
```

### 4.2 Démarrer le producer Python (rejeu des événements)

```bash
pip install -r streaming/producer/requirements.txt
python streaming/producer/producer.py --csv data/2019-Oct.csv --rate 50
```

Paramètres disponibles : `--bootstrap-server` (défaut `localhost:29092`), `--topic` (défaut `events`), `--rate` (événements/sec), `--limit` (0 = illimité).

## 5. Tests & données de démonstration

### Tests unitaires de la logique de fusion

```bash
PYTHONPATH=serving pytest serving/tests/test_fusion.py
```

### Données simulées (optionnel, pour tester le dashboard sans Spark)

```bash
MONGO_URI=mongodb://localhost:27017 python serving/seed_mock.py
# Nettoyage :
MONGO_URI=mongodb://localhost:27017 python serving/seed_mock.py --clean
```

## 6. Notebooks d'analyse

- [batch/notebooks/eda_dataset.ipynb](batch/notebooks/eda_dataset.ipynb) : exploration complète et analyse statistique du dataset brut (`data/2019-Oct.csv` — qualité des données, entonnoir de conversion, dynamique temporelle, prix/marques, distributions et corrélations des 7 variables RFM & comportementales).
- [batch/notebooks/exploration.ipynb](batch/notebooks/exploration.ipynb) : résultats de la segmentation K-Means (méthode du coude, score de silhouette, stabilité des segments, interprétation métier et analyse critique Lambda vs Kappa).
