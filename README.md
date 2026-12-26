@"
# Segmentation Clients en Temps Réel — Architecture Lambda

Projet de fin de module Big Data (2026–2027) : segmentation client hybride combinant une couche Batch (HDFS, PySpark, Spark MLlib K-Means), une couche Speed (Kafka, Spark Structured Streaming), une Serving Layer (MongoDB) et un dashboard Streamlit, orchestrés par Docker Compose.

## 1. Prérequis
- Docker Desktop
- Python 3.10+ (pour le producer)
- Dataset Kaggle (`eCommerce Events History in Cosmetics Shop`) placé dans `data/` (non versionné sur Git)

## 2. Lancer l'infrastructure
```bash
docker compose up -d --build